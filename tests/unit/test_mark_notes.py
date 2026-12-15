"""The sentences Loom answers about marked sections, check states, anchor warnings and
mirrored documents, worded once in `mark_notes`.

A defect these fail on: a note that drifts from the golden case an agent is told, a
commit printed at another length, a change the caller cannot read that still names its
path or commit, an owner told to fix text where it cannot be fixed, or a template added
or dropped without the catalogue."""

from __future__ import annotations

import re
import string
from datetime import datetime
from typing import Any

import pytest

from server.erasure.domain.scopes import ERASED
from server.knowledge.domain import mark_notes
from server.knowledge.domain.anchor_grammar import AnchorWarning
from server.knowledge.domain.mark_notes import ReaderVerdict, ServedPlace
from server.knowledge.domain.text_owner import LOOM_OWNER, TextOwner
from server.memory.domain import code_change
from tests.unit._served_marks import ANCHORED, CHECKED, LATEST, REPO, check, mark, part, unreadable

SOURCE = TextOwner(kind="source", source_name="wiki")
FILE = TextOwner(kind="file")
FIX = "fix docs/specs/auth.md in widgets and commit"


def _note(*marks: Any, checks: Any = (), owner: TextOwner = REPO, draft: bool = False) -> str:
    mode = mark_notes.write_mode(owner)
    return mark_notes.hit_note(
        list(marks), list(checks), owner=owner, mode=mode, draft_clears=draft
    )


def test_changed_hit_note_is_j1_golden() -> None:
    assert _note(mark(), checks=[check()]) == (
        " (code_state=changed) (the code this section describes changed: `validateToken` "
        "(body), now `verifyToken` at src/auth/verify.ts:12-40, anchored at 3f9c0a1b2c4d, "
        "changed in a1b2c3d4e5f6; check the code before relying on it; fix "
        "docs/specs/auth.md in widgets and commit)"
    )


def test_body_label_note() -> None:
    note = _note(mark(demotes=False, sorts_last=True, body_label=True))
    assert note == (
        " (code_state=changed) (the body of `validateToken` changed in a1b2c3d4e5f6, now "
        "`verifyToken` at src/auth/verify.ts:12-40; update the names in this section; the "
        f"section may still hold; {FIX})"
    )
    same_place = part(place=ServedPlace("src/auth/validate.ts", "validateToken", 3, 30))
    assert _note(mark(same_place, demotes=False, body_label=True)) == (
        " (code_state=changed) (the body of `validateToken` changed in a1b2c3d4e5f6; the "
        f"section may still hold; {FIX})"
    )


def test_moved_note_is_memory_wording() -> None:
    moved = part(state="moved", change_kind="")
    link = {
        "path": "src/auth/verify.ts",
        "symbol": "verifyToken",
        "start_line": 12,
        "end_line": 40,
        "was_path": "src/auth/validate.ts",
        "was_symbol": "validateToken",
    }
    assert _note(mark(moved, demotes=False, sorts_last=True)) == (
        f" (code_state=moved) (code moved: {code_change.moved_note([link])}; update the names "
        "in this section)"
    )


@pytest.mark.parametrize(
    ("over", "edit"),
    [
        (
            {"channel": "automatic", "declared": "validateToken"},
            "the section names `validateToken`, which no longer exists: update or remove that name",
        ),
        (
            {
                "kind": "glob",
                "channel": "frontmatter",
                "declared_in": "paths",
                "declared": "src/**",
            },
            "the `paths:` entry `src/**` matches no file",
        ),
        (
            {
                "channel": "frontmatter",
                "declared_in": "covers",
                "declared": "src/auth/validate.ts#validateToken",
            },
            "the `covers:` entry `src/auth/validate.ts#validateToken` names no definition",
        ),
        ({}, "the `loom:covers` line names `#validateToken`"),
    ],
    ids=["automatic", "frontmatter_glob", "frontmatter_symbol", "inline"],
)
def test_missing_note_edit_by_channel(over: dict[str, Any], edit: str) -> None:
    gone = part(state="missing", change_kind="", place=None, **over)
    assert _note(mark(gone)) == (
        f" (code_state=missing) (the code this section describes is gone, changed in "
        f"a1b2c3d4e5f6: {edit}; {FIX})"
    )


def test_unresolved_note() -> None:
    lost = part(state="unresolved", change_kind="", place=None)
    assert _note(mark(lost)) == (
        " (code_state=unresolved) (`validateToken` was renamed or removed and could not be "
        "followed, changed in a1b2c3d4e5f6: the `loom:covers` line names `#validateToken`; "
        f"{FIX})"
    )


def test_more_than_two_anchors_counts_rest() -> None:
    three = [
        part(key=f"p{i}", declared=f"#f{i}", was=ServedPlace("src/a.ts", f"f{i}", 1, 2))
        for i in range(3)
    ]
    moved = part(key="p9", state="moved", change_kind="")
    note = _note(mark(*three, moved))
    assert "`f0` (body)" in note and "`f1` (body)" in note and "`f2`" not in note
    assert "; +2 more; check the code before relying on it" in note  # f2 and the move


def test_the_worst_state_leads_the_note_and_its_label() -> None:
    note = _note(mark(part(key="a"), part(key="b", state="missing", change_kind="", place=None)))
    assert note.startswith(" (code_state=missing) (the code this section describes is gone")


def test_returned_parts_read_fresh_and_say_the_code_is_back() -> None:
    back = part(state="returned", change_kind="", place=None)
    note = _note(mark(back, demotes=False, sorts_last=True))
    assert note == (" (code is back to the text this section was written against: `validateToken`)")


def test_unreadable_change_gets_generic_note() -> None:
    hidden = mark(unreadable(part()), repo_labels=("payments-svc",))
    note = _note(hidden)
    assert note == (
        " (code_state=changed) (may be stale: the code this section describes changed since "
        "it was written; treat it as unverified, or ask someone who can read the repository)"
    )
    for secret in ("validateToken", "verifyToken", "src/", LATEST[:7], ANCHORED[:7], "ada"):
        assert secret not in note


@pytest.mark.parametrize(
    ("over", "clause"),
    [
        (
            {"state": "not_checked", "reason": "no_mirror", "checked_commit": ""},
            " (not checked: no git mirror on this server)",
        ),
        (
            {"state": "not_checked", "reason": "worker_off", "checked_commit": ""},
            " (not checked: the anchor worker is off)",
        ),
        (
            {"state": "not_checked", "reason": "not_indexed", "checked_commit": ""},
            " (not checked: the repository is not indexed)",
        ),
        (
            {"state": "not_checked", "reason": "unknown", "checked_commit": ""},
            " (not checked: unknown to this server, or you cannot read it)",
        ),
        ({"state": "behind"}, " (not checked since 0123456789ab: checks trail the indexed code)"),
        ({"state": "failing"}, " (not checked since 0123456789ab: the last checks failed)"),
        (
            {"state": "backfilling", "checked_commit": ""},
            " (not checked: existing documents are still being anchored)",
        ),
    ],
)
def test_not_checked_note_per_reason(over: dict[str, Any], clause: str) -> None:
    note = _note(mark(), checks=[check(**over)])
    assert note.startswith(" (code_state=unknown)" + clause + " (the code this section")
    # a section with no mark under a repository not checked still says so
    assert _note(checks=[check(**over)]) == " (code_state=unknown)" + clause


def test_nothing_to_say_is_empty() -> None:
    assert _note(checks=[check()]) == ""
    assert _note() == ""


_MODES: dict[tuple[str, ReaderVerdict], str] = {
    ("loom", "publish"): "publish",
    ("loom", "draft"): "draft",
    ("loom", "locked"): "protected",
    ("loom", "review_required"): "protected",
    ("repository", "publish"): "repository",
    ("repository", "draft"): "repository",
    ("repository", "locked"): "repository",
    ("repository", "review_required"): "repository",
    ("source", "publish"): "source",
    ("source", "draft"): "source_draft",
    ("source", "locked"): "source_protected",
    ("source", "review_required"): "source_protected",
    ("file", "publish"): "file",
    ("file", "draft"): "file_refused",
    ("file", "locked"): "file_protected",
    ("file", "review_required"): "file_refused",
}
_FIXES = {
    "publish": "fix it with knowledge.upsert",
    "draft": "your fix will be held as a draft for review",
    "protected": "protected: tell the user what should change",
    "repository": FIX,
    "source": "fix it in wiki",
    "source_draft": "fix it in wiki",
    "source_protected": "fix it in wiki",
    "file": "upload a new revision",
    "file_protected": "protected: tell the user what should change",
    "file_refused": "uploads by agents are refused here; tell the user a new revision is needed",
}
_GETS = {
    "publish": "send expected_revision: 7 when you write this document",
    "draft": "your write will be held as a draft for review",
    "protected": "protected: only a person can change it",
    "repository": (
        "edit docs/specs/auth.md in widgets and commit; if you are not working in that "
        "repository, tell the user"
    ),
    "source": "fix it in wiki; an edit here lasts until the next sync",
    "source_draft": (
        "fix it in wiki; an edit here is held as a draft for review and lasts until the next sync"
    ),
    "source_protected": "fix it in wiki; Loom's copy is protected, so an edit here is refused",
    "file": "upload a new revision",
    "file_protected": "protected: only a person can change it",
    "file_refused": "uploads by agents are refused here; tell the user a new revision is needed",
}
_OWNERS = {"loom": LOOM_OWNER, "repository": REPO, "source": SOURCE, "file": FILE}


@pytest.mark.parametrize(("kind", "verdict"), list(_MODES))
def test_every_owner_and_verdict(kind: str, verdict: ReaderVerdict) -> None:
    owner = _OWNERS[kind]
    mode = mark_notes.write_mode(owner, verdict)
    assert mode == _MODES[(kind, verdict)]
    fix = mark_notes.fix_clause(owner, mode, draft_clears=False)
    get = mark_notes.get_line(owner, mode, revision=7)
    assert (fix, get) == (_FIXES[mode], _GETS[mode])
    if kind == "file" and verdict != "publish":  # an agent cannot upload one
        assert "upload a new revision" not in fix + get


def test_a_live_revision_no_write_numbered_is_written_without_expected_revision() -> None:
    assert mark_notes.get_line(LOOM_OWNER, "publish", revision=0) == (
        "write this document without expected_revision: it has no revision number yet, and "
        "that write numbers it"
    )


def test_a_source_without_a_name_is_its_source() -> None:
    nameless = TextOwner(kind="source")
    assert mark_notes.fix_clause(nameless, "source", draft_clears=False) == "fix it in its source"


def test_leave_draft_replaces_fix() -> None:
    note = _note(mark(), owner=LOOM_OWNER, draft=True)
    assert note.endswith("; a draft waiting for review already changes this section: leave it)")
    assert "knowledge.upsert" not in note


def test_check_line_documents_off_is_j1_exact() -> None:
    off = check(documents_off=True, anchored=False)
    assert mark_notes.check_line(off) == (
        "widgets: repository documents are off, so its Markdown files are not checked "
        "(loom docs enable --repo widgets)"
    )


def test_check_line_documents_off_with_anchors_follows_the_state() -> None:
    assert mark_notes.check_line(check(documents_off=True)) == (
        "Loom has checked widgets up to 0123456789ab (level with the index); widgets: "
        "repository documents are off, so its Markdown files are not checked (loom docs "
        "enable --repo widgets)"
    )


def test_check_line_quotes_a_repository_name_for_the_shell() -> None:
    off = check(repo_label="acme widgets", documents_off=True, anchored=False)
    assert mark_notes.check_line(off).endswith("(loom docs enable --repo 'acme widgets')")


def test_check_line_non_reader_has_no_commit() -> None:
    hidden = {"repo_label": "payments-svc", "checked_commit": "", "lag_s": 0, "readable": False}
    assert mark_notes.check_line(check(**hidden)) == "Loom has checked payments-svc"
    assert mark_notes.check_line(check(state="behind", **hidden)) == (
        "payments-svc: checks are behind the index"
    )
    assert mark_notes.check_line(check(state="failing", **hidden)) == (
        "payments-svc: anchor checks fail"
    )


def test_behind_reads_apart_from_checked() -> None:
    assert mark_notes.check_line(check(lag_s=600)) == "Loom has checked widgets up to 0123456789ab"
    assert mark_notes.check_line(check(state="behind", lag_s=35 * 60)) == (
        "widgets: checks are 35 min behind the index (checked up to 0123456789ab)"
    )
    assert mark_notes.check_line(check(state="behind", lag_s=3 * 3600 + 59)) == (
        "widgets: checks are 3 h behind the index (checked up to 0123456789ab)"
    )
    assert mark_notes.check_line(check(state="failing", error="git fetch timed out")) == (
        "widgets: anchor checks fail: git fetch timed out"
    )
    assert mark_notes.check_line(check(state="not_checked", reason="no_mirror")) == (
        "widgets: not checked: no git mirror on this server"
    )
    assert mark_notes.check_line(check(state="backfilling")) == (
        "widgets: Loom is anchoring existing documents; marks start when it finishes"
    )


def test_commits_are_twelve_characters() -> None:
    texts = [
        _note(mark()),
        mark_notes.check_line(check(state="behind", lag_s=60)),
        mark_notes.synth_stale_line(mark()),
        mark_notes.warning_text(AnchorWarning("glob_matches_nothing", "src/**", detail=LATEST)),
    ]
    for text in texts:
        assert LATEST[:12] in text or CHECKED[:12] in text, text
        assert LATEST[:13] not in text and CHECKED[:13] not in text and ANCHORED[:13] not in text


def test_trust_class() -> None:
    assert mark_notes.trust_class(mark()) == "possibly_stale"
    # a demoting mark is possibly stale whatever else it holds
    assert mark_notes.trust_class(mark(part(), part(key="m", state="moved"))) == "possibly_stale"
    labelled = mark(part(), part(key="m", state="moved"), demotes=False, body_label=True)
    assert mark_notes.trust_class(labelled) == "code_changed_body"
    assert mark_notes.trust_class(mark(part(state="moved"), demotes=False)) == "code_moved"
    assert mark_notes.trust_class(mark(part(state="returned"), demotes=False)) == "back"


def test_cannot_check_note_names_the_declared_reference() -> None:
    assert mark_notes.cannot_check_note(mark()) == ""
    for label in ("payments-svc", "repo:r1", mark_notes.DEFAULT_REPOSITORY):
        hidden = mark(unreadable(part()), repo_labels=(label,))
        assert mark_notes.cannot_check_note(hidden) == (
            f"Only someone who can read {label} can check this; ask a steward who can"
        )
    # of two repositories, only the one the caller cannot read is named
    two = mark(
        part(),
        unreadable(part(key="p2", repo_id="r2")),
        repo_ids=("r1", "r2"),
        repo_labels=("widgets", "payments-svc"),
    )
    assert "payments-svc can check" in mark_notes.cannot_check_note(two)
    assert "widgets" not in mark_notes.cannot_check_note(two)


def test_reason_unknown_words() -> None:
    assert mark_notes.reason_words("not_checked", "unknown") == (
        "unknown to this server, or you cannot read it"
    )
    assert mark_notes.reason_words("checked", "unknown") == ""


def test_synth_stale_line_names_the_first_clause_and_commit() -> None:
    assert mark_notes.synth_stale_line(mark()) == (
        "[Loom: this section may be stale: the code this section describes changed, a1b2c3d4e5f6]"
    )
    gone = mark(part(state="unresolved", place=None))
    assert mark_notes.synth_stale_line(gone) == (
        "[Loom: this section may be stale: `validateToken` was renamed or removed and could "
        "not be followed, a1b2c3d4e5f6]"
    )
    hidden = mark(unreadable(part()))
    assert mark_notes.synth_stale_line(hidden) == (
        "[Loom: this section may be stale: the code this section describes changed]"
    )


def test_synth_stale_line_leads_with_the_worst_part_as_the_note_does() -> None:
    both = mark(part(key="a"), part(key="b", state="missing", change_kind="", place=None))
    assert mark_notes.synth_stale_line(both) == (
        "[Loom: this section may be stale: the code this section describes is gone, a1b2c3d4e5f6]"
    )
    assert _note(both).startswith(" (code_state=missing) (the code this section describes is gone")


def test_once_per_reply_sentences() -> None:
    plain = {"code_state": "", "text_owner": {"kind": "loom"}, "stale_anchors": []}
    assert mark_notes.once_per_reply([plain]) == ""
    fresh = plain | {"code_state": "fresh"}
    assert mark_notes.once_per_reply([plain, fresh]) == code_change.INDEXED + "."
    marked = fresh | {
        "code_state": "changed",
        "text_owner": {"kind": "repository"},
        "stale_anchors": [{"key": "p1"}],
    }
    assert mark_notes.once_per_reply([marked, fresh]) == (
        code_change.INDEXED + ". " + mark_notes.BRANCH_FIX_ONCE
    )


@pytest.mark.parametrize(
    ("warning", "text"),
    [
        (
            AnchorWarning("glob_matches_nothing", "src/auht/**", detail=LATEST),
            "src/auht/** matches no file at a1b2c3d4e5f6",
        ),
        # a caller who cannot read every repository of the scope is not told the commit
        (AnchorWarning("glob_matches_nothing", "src/auht/**"), "src/auht/** matches no file"),
        (
            AnchorWarning("glob_matches_nothing", "src/**", detail="ambiguous_repositories"),
            "`src/**` matches files in more than one of this document's repositories, so it "
            "is not tracked",
        ),
        (
            AnchorWarning("symbol_unresolved", "#charge", detail=f"ambiguous@{LATEST}"),
            "`#charge` names several definitions at a1b2c3d4e5f6: write it with its file "
            "(`path#Name`)",
        ),
        (
            AnchorWarning("symbol_unresolved", "#charge", detail=f"not_found@{LATEST}"),
            "`#charge` names no definition at a1b2c3d4e5f6",
        ),
        (AnchorWarning("repository_unknown", "acme/nothing"), None),
        (
            AnchorWarning("repository_unknown"),
            "the namespace's default repository is unknown to this server, or you cannot read it",
        ),
        (
            AnchorWarning("bad_syntax", "<!-- loom:covers -->", detail="empty"),
            "`<!-- loom:covers -->` is not an anchor: empty",
        ),
    ],
)
def test_warning_text(warning: AnchorWarning, text: str | None) -> None:
    expected = text or "repository `acme/nothing` is unknown to this server, or you cannot read it"
    assert mark_notes.warning_text(warning) == expected


def test_warnings_note_counts_and_names_the_first() -> None:
    one = AnchorWarning("glob_matches_nothing", "src/auht/**", detail=LATEST)
    assert mark_notes.warnings_note([]) == ""
    assert mark_notes.warnings_note([one]) == (
        "Stored; 1 anchor is not tracked: src/auht/** matches no file at a1b2c3d4e5f6."
    )
    assert mark_notes.warnings_note([one, one, one]) == (
        "Stored; 3 anchors are not tracked: src/auht/** matches no file at a1b2c3d4e5f6; +2 more."
    )


# The keys of Appendix B that the server holds; a key added to or dropped from the
# module without the catalogue fails here.
_CATALOGUE = frozenset(
    {
        "BRANCH_FIX_ONCE",
        "LEAVE_DRAFT",
        "mine_none",
        "repo_needs_stale",
        "stale_since_needs_stale",
        "cause_needs_stale",
        "rests_on_invalid",
        "rests_on_needs_namespace",
        "actor.agent",
        "actor.person",
        "actor.worker",
        "cannot_check.code",
        "cannot_check.decision",
        "cannot_check.source",
        "check.backfilling",
        "check.behind",
        "check.behind_unread",
        "check.checked",
        "check.checked_unread",
        "check.documents_off",
        "check.failing",
        "check.failing_unread",
        "check.not_checked",
        "edit.automatic",
        "edit.frontmatter_path",
        "edit.frontmatter_symbol",
        "edit.inline",
        "edit.renamed",
        "edit.head",
        "edit.short",
        *(f"edit.{m}" for m in _FIXES),
        "checkout.changes",
        "checkout.still_names",
        "checkout.predates",
        "documents_enable_effects",
        "documents_off_notice",
        "documents_off.can_enable",
        "documents_off.ask_admin",
        "documents_off.agent",
        "overflow.one",
        "overflow.many",
        "overflow.edit_one",
        "overflow.edit_many",
        "overflow.marks_one",
        "overflow.marks_many",
        *(f"fix.{m}" for m in _FIXES),
        *(f"get.{m}" for m in _GETS),
        "get.unnumbered",
        "hit.changed",
        "hit.changed_body",
        "hit.changed_part",
        "hit.label",
        "hit.missing",
        "hit.moved",
        "hit.not_checked",
        "hit.not_checked_since",
        "hit.returned",
        "hit.unreadable",
        "hit.unresolved",
        "hook.location",
        "hook.location_repository",
        "hook.anchor_symbol",
        "hook.anchor_file",
        "hook.anchor_glob",
        "hook.line",
        "hook.short_line",
        "hook.pointer_repository",
        "hook.pointer",
        "hook.note",
        "hook.substituted",
        "hook.documents_header",
        "hook.marks_header",
        "hook.mark_line",
        "hidden.omitted",
        "link_warning.bad_syntax",
        "link_warning.limit_exceeded",
        "link_warning.replaces_unknown",
        "link_warning.replaces_unverified",
        "once.indexed",
        "reason.backfilling",
        "reason.behind",
        "reason.failing",
        "reason.no_mirror",
        "reason.not_indexed",
        "reason.unknown",
        "reason.worker_off",
        "replaced.readable",
        "replaced.unreadable",
        "source.deleted",
        "source.deleted_unread",
        "source.first.deleted",
        "source.first.deleted_unread",
        "source.first.gone",
        "source.first.revised",
        "source.first.revised_unread",
        "source.gone",
        "source.returned",
        "source.revised",
        "source.revised_unread",
        "source.several",
        "synth_stale",
        "synth_stale_decision",
        "synth_stale_source",
        "synth_stale_unread",
        "warning.bad_loom_repo",
        "warning.bad_syntax",
        "warning.glob_ambiguous_repositories",
        "warning.glob_matches_nothing",
        "warning.glob_matches_nothing_repos",
        "warning.limit_exceeded",
        "warning.no_repository_scope",
        "warning.repository_unknown",
        "warning.repository_unknown_default",
        "warning.symbol_ambiguous",
        "warning.symbol_ambiguous_repositories",
        "warning.symbol_not_found",
        "warnings_note",
        "written_when",
        # REFUSALS
        "approved_sha256",
        "author_drafts_max",
        "cannot_read_change",
        "confirm_forms_combined",
        "confirm_mark_names_sources",
        "confirm_moved_on",
        "confirm_note_required",
        "confirm_section_unknown",
        "confirm_seen_commit_required",
        "confirm_source_deleted",
        "confirm_source_moved_on",
        "confirm_source_section",
        "confirm_section_not_document",
        "decision_changed",
        "conflict",
        "conflict_create_only",
        "conflict_draft_decided",
        "conflict_draft_unknown",
        "conflict_no_actor",
        "conflict_nothing_live",
        "conflict_own_draft",
        "conflict_unnumbered",
        "derived_from_unknown",
        "document_protected",
        "document_protected_no_actor",
        "draft_decided",
        "draft_live",
        "draft_outdated",
        "draft_person_only",
        "draft_stored",
        "draft_stored_new",
        "draft_stored_replaces",
        "draft_stored_source",
        "namespace_drafts_max",
        "download_hidden",
        "include_hidden_person_only",
        "hidden_visible_person_only",
        "rollout_incomplete",
        "hidden_passage_unknown",
        "hidden_visible_too_many",
        "upload_or_recheck",
        "recheck_fields",
        "not_extracted",
        "no_original",
        "mirrored_from_repository",
        "replaces_protected",
        "replaces_protected_no_actor",
        "replaces_unknown",
        "namespace_protected",
        "namespace_protected_no_actor",
        "person_token_rules",
        "policy_person_only",
        "prefix_protected",
        "prefix_protected_no_actor",
        "protect_repository_document",
        "protection_owner",
        "protection_owner_no_actor",
        "protection_person_only",
        "review_required",
        "rules_changed",
        "rules_person_only",
        "rules_unread",
        "rules_unread_many",
        "scope_person_only",
        "scope_protected",
        "scope_review_required",
    }
)


_CALL = re.compile(r"loom_op [\w.]+ \{[^{}]*\}")


def _filled(template: str) -> str:
    names = {f for _, f, _, _ in string.Formatter().parse(template) if f}
    values: dict[str, Any] = {n: "x" for n in names}
    if "at" in names:
        values["at"] = datetime(2026, 12, 1, 9, 0)
    return template.format_map(values)


def test_catalogue_keys() -> None:
    assert set(mark_notes.TEMPLATES) | set(mark_notes.REFUSALS) == _CATALOGUE
    assert not set(mark_notes.TEMPLATES) & set(mark_notes.REFUSALS)
    for template in [*mark_notes.TEMPLATES.values(), *mark_notes.REFUSALS.values()]:
        # a ready-to-run call writes its arguments in braces
        assert "{" not in _CALL.sub("", _filled(template))


def test_location_names_a_section_by_its_file_or_its_address() -> None:
    """Fails when a repository's document is not named by its file, another document
    loses its address's brackets (a `[...]` read as an optional part), or the document
    level and the preamble keep a heading part."""
    repo = TextOwner(kind="repository", repo="r1", repo_path="docs/specs/auth.md")
    loom = TextOwner(kind="loom")
    assert (
        mark_notes.location(
            repo, source_uri="repo-doc:r1:docs/specs/auth.md", title="Auth", section_path=["A", "B"]
        )
        == "docs/specs/auth.md › A › B"
    )
    assert (
        mark_notes.location(repo, source_uri="repo-doc:r1:x.md", title="X", section_path=[])
        == "docs/specs/auth.md"
    )
    assert (
        mark_notes.location(
            loom, source_uri="notes/[draft] {x}", title="Billing", section_path=["Refunds"]
        )
        == "[notes/[draft] {x}] Billing › Refunds"
    )
    assert mark_notes.location(loom, source_uri="notes/a", title="A", section_path=()) == (
        "[notes/a] A"
    )
    assert mark_notes.location(loom, source_uri="notes/a", title="", section_path=["H"]) == (
        "[notes/a] › H"
    )


def test_enable_effects_are_the_notices_effects_without_also() -> None:
    """`loom docs enable` prints the effects sentence the documents-off notice words as one
    more thing turning it on does."""
    effects = mark_notes.documents_enable_effects("widgets")
    assert effects == (
        "Turning it on puts widgets' Markdown in loom_search and the file hook for everyone "
        "who reads widgets, and makes Loom's copies read-only (you edit the file and commit)."
    )
    notice = mark_notes.documents_off_notice("widgets", can_enable=True)
    assert effects.replace("Turning it on ", "Turning it on also ") in notice


def test_mirrored_refusal_is_prd_text() -> None:
    text = mark_notes.refusal_text(
        "mirrored_from_repository",
        uri="repo-doc:r1:docs/specs/auth.md",
        repo_path="docs/specs/auth.md",
        repo="widgets",
    )
    assert text == (
        "repo-doc:r1:docs/specs/auth.md is mirrored from docs/specs/auth.md in widgets; edit "
        "that file and commit (if you are not working in that repository, tell the user). The "
        "mark clears when the commit reaches trunk; never confirm a section you changed in an "
        "unmerged branch."
    )


def test_confirm_refusals_are_appendix_text() -> None:
    moved_on = mark_notes.refusal_text("confirm_moved_on", section="Refunds", commit="a1b2c3d4e5f6")
    assert (
        moved_on == "Not confirmed: Refunds changed again in a1b2c3d4e5f6. Read that change first."
    )
    unknown = mark_notes.refusal_text(
        "confirm_section_unknown", index=1, uri="doc://guide.md", section="Setup"
    )
    assert unknown == (
        'confirm[1]: no single section of doc://guide.md is addressed as "Setup"; use the '
        'heading path joined with " > ".'
    )
    assert mark_notes.refusal_text("cannot_read_change") == (
        "Not confirmed: you cannot read the change behind this mark. Tell the user; someone "
        "who can read it must check the section."
    )


def test_an_erased_writer_is_named_as_no_one() -> None:
    """A user erasure writes `<erased>` over the user's name: a note names no one rather
    than an agent called `<erased>`."""
    assert mark_notes.actor_label(ERASED) == ""
    assert mark_notes.actor_label("human:dana") == "dana (person)"


def test_every_refusal_formats_and_names_no_person_tool() -> None:
    for key, template in mark_notes.REFUSALS.items():
        assert "loom docs" not in template, key
        assert template.replace("in the Library", "").count("Library") == 0, key
        assert _filled(template).endswith("."), key
    with pytest.raises(KeyError):
        mark_notes.refusal_text("mirrored_from_repository", uri="u")


def _decision_mark() -> Any:
    """A decision mark as this build serves it: its parts as stored, none readable."""
    p = unreadable(
        part(
            key="team-arch/decision:" + "a" * 16,
            kind="decision",
            channel="frontmatter",
            declared="",
            repo_id="",
            state="revised",
            change_kind="revised",
        )
    )
    return mark(
        p,
        cause="decision",
        section_key="",
        section="",
        section_path=(),
        repo_ids=(),
        code_namespaces=(),
        repo_labels=(),
        change_readable=False,
        first_commit="",
        latest_commit="",
        latest_commit_author="",
        demotes=True,
    )


def test_a_decision_mark_is_never_worded_as_code() -> None:
    """Fails when a document resting on a changed decision is told its code changed, or
    is sent to a repository's reader to check it."""
    m = _decision_mark()
    assert _note(m) == ""
    assert mark_notes.trust_class(m) == "possibly_stale"
    assert mark_notes.cannot_check_note(m) == (
        "Only someone who can read the decisions this document names can check this; "
        "ask a steward who can"
    )
    assert mark_notes.synth_stale_line(m) == (
        "[Loom: this document may be stale: a decision it rests on changed]"
    )
