"""The sentences Loom answers an agent or a person about its documents, worded once.

`TEMPLATES` holds every fixed template and `REFUSALS` every refusal, each under its key
of the string catalogue; the functions below pick and fill them: how a write that stored
nothing names the live revision (`conflict_note`), where a document's text is fixed
(`write_mode`, `fix_clause`, `get_line`), what a marked section's note says (`hit_note`,
`mark_note`, `replaced_line`), a repository's check state (`check_line`), what turning its
documents on does (`documents_enable_effects`), an anchor warning (`warning_text`), a
frontmatter replaces entry not linked (`link_warning_text`), how a line names a section
(`location`) and the file hook's lines (`hook_row_lines`, `edit_line`, `checkout_lines`,
`overflow_line`, `documents_off_notice`). A template's `[...]` part is printed only when
every value it names is set (`_fill`). Pure: no I/O."""

from __future__ import annotations

import re
import shlex
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Literal

from server.core.invisible_chars import json_literal
from server.erasure.domain.scopes import ERASED
from server.knowledge.domain import marks as marks_domain
from server.knowledge.domain.document_links import REPLACES_MAX, UNVERIFIED
from server.knowledge.domain.sections import ALT_SEPARATOR
from server.knowledge.domain.sources import SOURCE_METADATA_OWNERS
from server.memory.domain import code_change, review_policy, trust

if TYPE_CHECKING:
    from server.knowledge.domain.anchor_grammar import AnchorWarning
    from server.knowledge.domain.document_links import LinkWarning
    from server.knowledge.domain.text_owner import TextOwner
    from server.knowledge.domain.write_outcome import DocumentCurrent

WriteMode = Literal[
    "publish",
    "draft",
    "protected",
    "repository",
    "source",
    "source_draft",
    "source_protected",
    "file",
    "file_protected",
    "file_refused",
]
# a reader's review verdict on a document that is not a repository's
ReaderVerdict = Literal["publish", "draft", "locked", "review_required"]
TrustClass = Literal["possibly_stale", "code_changed_body", "code_moved", "back"]
NAMED = 2  # anchors a note and a lean hit name before "+N more"
COMMIT_CHARS = 12  # every commit a sentence prints; fields carry the full sha
BRANCH_FIX_ONCE = "A mark your branch already fixes clears at the merge: don't confirm it."
LEAVE_DRAFT = "a draft waiting for review already changes this section: leave it"
# how a sentence names a repository to a caller who cannot read it, when the document
# names it by no reference of its own: the namespace's default, or nothing on the page
DEFAULT_REPOSITORY = "this namespace's default repository"
UNREADABLE_REPOSITORY = "a repository you cannot read"
NO_SOURCE_NAME = "its source"
_LEVEL = " (level with the index)"  # check.checked's tail when the check is level

TEMPLATES: dict[str, str] = {
    # How a note names a writer (`actor_label`) and when it wrote (`written_when`).
    "actor.person": "{name} (person)",
    "actor.agent": "{name} (agent)",
    "actor.worker": "Loom ({name})",
    "written_when": "{at:%Y-%m-%d %H:%M} UTC",
    # Where to fix a section's text, by write mode (`fix_clause`).
    "fix.publish": "fix it with knowledge.upsert",
    "fix.draft": "your fix will be held as a draft for review",
    "fix.protected": "protected: tell the user what should change",
    "fix.repository": "fix {repo_path} in {repo} and commit",
    "fix.source": "fix it in {source_name}",
    "fix.source_draft": "fix it in {source_name}",
    "fix.source_protected": "fix it in {source_name}",
    "fix.file": "upload a new revision",
    "fix.file_protected": "protected: tell the user what should change",
    "fix.file_refused": (
        "uploads by agents are refused here; tell the user a new revision is needed"
    ),
    "LEAVE_DRAFT": LEAVE_DRAFT,
    # How to change a document, on knowledge.get (`get_line`).
    "get.publish": "send expected_revision: {revision} when you write this document",
    "get.unnumbered": (
        "write this document without expected_revision: it has no revision number yet, and "
        "that write numbers it"
    ),
    "get.draft": "your write will be held as a draft for review",
    "get.protected": "protected: only a person can change it",
    "get.repository": (
        "edit {repo_path} in {repo} and commit; if you are not working in that repository, "
        "tell the user"
    ),
    "get.source": "fix it in {source_name}; an edit here lasts until the next sync",
    "get.source_draft": (
        "fix it in {source_name}; an edit here is held as a draft for review and lasts until "
        "the next sync"
    ),
    "get.source_protected": (
        "fix it in {source_name}; Loom's copy is protected, so an edit here is refused"
    ),
    "get.file": "upload a new revision",
    "get.file_protected": "protected: only a person can change it",
    "get.file_refused": (
        "uploads by agents are refused here; tell the user a new revision is needed"
    ),
    # A marked section's note on a hit (`hit_note`) and on a mark (`mark_note`).
    "hit.label": " (code_state={state})",
    "hit.not_checked_since": " (not checked since {c}: {reason})",
    "hit.not_checked": " (not checked: {reason})",
    "hit.unreadable": (
        " (may be stale: the code this section describes changed since it was written; "
        "treat it as unverified, or ask someone who can read the repository)"
    ),
    "hit.changed_body": (
        "the body of {a1} changed in {c}[, now {n_at}; update the names in this section]"
        "[; {a2}][; +{n} more]; the section may still hold; {fix}"
    ),
    "hit.changed": (
        "the code this section describes changed: {p1}[; {p2}][; +{n} more]; check the code "
        "before relying on it; {fix}"
    ),
    "hit.changed_part": (
        "{a} ({signature_or_body})[, now {n_at}], anchored at {c_anchored}, changed in {c}"
    ),
    "hit.missing": (
        "the code this section describes is gone, changed in {c}: {edit1}[; {edit2}]"
        "[; +{n} more]; {fix}"
    ),
    "hit.unresolved": (
        "{a} was renamed or removed and could not be followed, changed in {c}: {edit1}"
        "[; {edit2}][; +{n} more]; {fix}"
    ),
    "hit.moved": "code moved: {moved_note}; update the names in this section",
    "hit.returned": (
        "code is back to the text this section was written against: {a1}[; {a2}][; +{n} more]"
    ),
    "edit.automatic": (
        "the section names `{name}`, which no longer exists: update or remove that name"
    ),
    "edit.frontmatter_path": "the `{declared_in}:` entry `{declared}` matches no file",
    "edit.frontmatter_symbol": "the `{declared_in}:` entry `{declared}` names no definition",
    "edit.inline": "the `loom:covers` line names `{declared}`",
    "once.indexed": code_change.INDEXED + ".",
    "BRANCH_FIX_ONCE": BRANCH_FIX_ONCE,
    "synth_stale": "[Loom: this section may be stale: {what_changed}, {c}]",
    # the commit is printed only to a caller who reads the mark's repositories
    "synth_stale_unread": "[Loom: this section may be stale: {what_changed}]",
    "synth_stale_source": "[Loom: this page may be stale: {what_changed}]",
    "synth_stale_decision": "[Loom: this document may be stale: a decision it rests on changed]",
    "cannot_check.code": "Only someone who can read {repos} can check this; ask a steward who can",
    "cannot_check.source": (
        "Only someone who can read this page's sources can check this; ask a steward who can"
    ),
    "cannot_check.decision": (
        "Only someone who can read the decisions this document names can check this; "
        "ask a steward who can"
    ),
    # What a page built from other documents is told of a source that changed
    # (`source_clause`); `display` is the source's address, with its namespace when it is
    # not the page's, and `more` counts the note's other parts.
    "source.revised": (
        "built from {display}, now revision {now}, was {used}[; +{more} more]: check it "
        "before relying on this page"
    ),
    "source.deleted": (
        "built from {display}, which was deleted[; +{more} more]: check it before relying "
        "on this page"
    ),
    "source.gone": (
        "a document it was built from is no longer available[; +{more} more]: check before "
        "relying on this page"
    ),
    "source.revised_unread": (
        "a source you cannot read changed since this page was built[; +{more} more]"
    ),
    "source.deleted_unread": "a source you cannot read is no longer available[; +{more} more]",
    # Several changed: how many, the first in its `source.first.*` words, then the check.
    "source.several": (
        "built from {total} documents, {n} changed since: {first}[; +{more} more]; check "
        "them before relying on this page"
    ),
    "source.first.revised": "{display} is now revision {now}, was {used}",
    "source.first.deleted": "{display} was deleted",
    "source.first.gone": "one is no longer available",
    "source.first.revised_unread": "one you cannot read changed",
    "source.first.deleted_unread": "one you cannot read is no longer available",
    "source.returned": "{display} is back to the text this page was built from[; +{n} more]",
    # A document a live document replaces (`replaced_line`): the replacer as its reader
    # may know of it; `{named}` is `[<address>] <title>`.
    "replaced.readable": "replaced by {named}: read that one instead",
    "replaced.unreadable": "replaced by a document you cannot read",
    # A frontmatter replaces or supersedes entry stored but not linked (`link_warning_text`).
    "link_warning.replaces_unknown": (
        "Stored; {key}: {declared} is not linked: it names no document you can write."
    ),
    "link_warning.replaces_unverified": (
        "Stored; {key}: {declared} is not linked yet: the next save by a person or an agent "
        "links it."
    ),
    "link_warning.bad_syntax": "Stored; {key}: {declared} is not a document address ({detail}).",
    "link_warning.limit_exceeded": (
        "Stored; only the first {max} replaces and supersedes entries are linked."
    ),
    # A repository's check state (`check_line`) and its reason (`reason_words`).
    "check.checked": "Loom has checked {repo} up to {c}",
    "check.checked_unread": "Loom has checked {repo}",
    "check.behind": "{repo}: checks are {lag} behind the index (checked up to {c})",
    "check.behind_unread": "{repo}: checks are behind the index",
    "check.failing": "{repo}: anchor checks fail: {error}",
    "check.failing_unread": "{repo}: anchor checks fail",
    "check.backfilling": (
        "{repo}: Loom is anchoring existing documents; marks start when it finishes"
    ),
    "check.not_checked": "{repo}: not checked: {reason}",
    "check.documents_off": (
        "{repo}: repository documents are off, so its Markdown files are not checked "
        "(loom docs enable --repo {repo_arg})"
    ),
    "reason.no_mirror": "no git mirror on this server",
    "reason.worker_off": "the anchor worker is off",
    "reason.not_indexed": "the repository is not indexed",
    "reason.unknown": "unknown to this server, or you cannot read it",
    "reason.behind": "checks trail the indexed code",
    "reason.failing": "the last checks failed",
    "reason.backfilling": "existing documents are still being anchored",
    # A `mine` list with nothing to list (`mine_none`).
    "mine_none": (
        "Nothing listed is yours to act on: no document of {namespaces} names you as its "
        "steward or fallback steward."
    ),
    # What is wrong with an anchor a write could not track (`warning_text`).
    "warning.bad_syntax": "`{declared}` is not an anchor: {detail}",
    "warning.bad_loom_repo": (
        "loom-repo: `{declared}` names no repository: write it as code.repos lists it "
        "(`widgets` or `acme/widgets`), with its host (`github.com/acme/widgets`), or by its id"
    ),
    "warning.no_repository_scope": (
        "this document names no repository: add a line such as `loom-repo: acme/widgets` (a "
        "repository as code.repos lists it) to its frontmatter, or set the namespace's default "
        "repository (document_repo)"
    ),
    "warning.limit_exceeded": "anchors past {detail} are not tracked",
    # a commit is printed only to a caller who reads every repository of the scope
    "warning.glob_matches_nothing": "{declared} matches no file[ at {c}]",
    "warning.glob_matches_nothing_repos": (
        "{declared} matches no file in this document's repositories"
    ),
    "warning.glob_ambiguous_repositories": (
        "`{declared}` matches files in more than one of this document's repositories, so it is "
        "not tracked"
    ),
    "warning.repository_unknown": (
        "repository `{declared}` is unknown to this server, or you cannot read it"
    ),
    "warning.repository_unknown_default": (
        "the namespace's default repository is unknown to this server, or you cannot read it"
    ),
    "warning.symbol_not_found": "`{declared}` names no definition[ at {c}]",
    "warning.symbol_ambiguous": (
        "`{declared}` names several definitions[ at {c}]: write it with its file (`path#Name`)"
    ),
    "warning.symbol_ambiguous_repositories": (
        "`{declared}` is defined in more than one of this document's repositories, so it is "
        "not tracked: write it with its file (`path#Name`)"
    ),
    "warnings_note": "Stored; {n} anchor{s} {is_are} not tracked: {first}[; +{more} more].",
    # How a line names a section (`location`): a repository's document by its file, any
    # other by its address and title. The document level and the preamble drop the
    # heading part.
    "hook.location_repository": "{repo_path} › {heading_path}",
    "hook.location": "[{source_uri}] {title} › {heading_path}",
    # The file hook's lines of a covering row (`anchor_phrase`, `row_line`, `pointer`,
    # `row_note`); a row by an agent names it, so agent-written text is never anonymous.
    "hook.anchor_symbol": "describes {name}",
    "hook.anchor_file": "covers this file",
    "hook.anchor_glob": "covers {declared}",
    "hook.line": "  - {location} ({anchor_phrase})[, by {author}]",
    "hook.short_line": "  - {location}",
    "hook.pointer_repository": "    Read it in your checkout: {location}",
    "hook.pointer": (
        "    Read it: loom_op knowledge.outline "
        "{{namespace: {ns}, source_uri: {uri}, section_path: {path}}}"
    ),
    "hook.note": "    {note}",
    "hook.substituted": "    (nearer sections are possibly stale; showing {location})",
    "hook.documents_header": "Docs covering {path} (Loom):",
    # every open mark of the document read, whatever its trust class
    "hook.marks_header": "Marked sections in {path} (Loom):",
    "hook.mark_line": "  - {location}: {note}",
    # What a marked repository section's local copy says (`checkout_lines`).
    "checkout.changes": (
        "    {location}: your checkout changes this section; the mark clears when your change "
        "reaches trunk, no confirm needed"
    ),
    "checkout.still_names": (
        "    {location}: your checkout changes this section but still names {name}: {edit}"
    ),
    "checkout.predates": (
        "    {location}: your checkout predates {c}, which marked this section: {note}"
    ),
    "edit.renamed": "the section names `{was}`, which is now `{name}`: update that name",
    # The line before an edit of code a section describes (`edit_line`): the head, then
    # what the writer's change asks of the section by write mode; the short form once the
    # session's document budget is spent (`edit_line_short`).
    "edit.head": "{location} describes {symbol} in this file",
    "edit.short": "{location} describes {symbol} in this file.",
    "edit.publish": (
        "; when your change reaches trunk the section will be marked possibly stale: update it "
        "then with knowledge.upsert."
    ),
    "edit.draft": (
        "; when your change reaches trunk the section will be marked possibly stale: your "
        "update will be held as a draft for review."
    ),
    "edit.protected": (
        "; when your change reaches trunk the section will be marked possibly stale: it is "
        "protected, so tell the user what should change."
    ),
    "edit.repository": (
        "; if your change makes that section wrong, update it in the same pull request."
    ),
    "edit.source": "; fix it in {source_name} after the merge.",
    "edit.source_draft": "; fix it in {source_name} after the merge.",
    "edit.source_protected": "; fix it in {source_name} after the merge.",
    "edit.file": (
        "; when your change reaches trunk the section will be marked possibly stale: upload a "
        "new revision then."
    ),
    "edit.file_protected": (
        "; when your change reaches trunk the section will be marked possibly stale: it is "
        "protected, so tell the user what should change."
    ),
    "edit.file_refused": (
        "; when your change reaches trunk the section will be marked possibly stale: uploads by "
        "agents are refused here, so tell the user a new revision is needed."
    ),
    # The ready-to-run call for the rows a part leaves out (`overflow_line`,
    # `marks_overflow_line`); values JSON-quoted, keys bare.
    "overflow.one": (
        "  1 more covering section: loom_op knowledge.covering {{path: {path}, repo: {repo}}}"
    ),
    "overflow.many": (
        "  {n} more covering sections: loom_op knowledge.covering {{path: {path}, repo: {repo}}}"
    ),
    "overflow.edit_one": (
        "1 more section describes code in this file: loom_op knowledge.covering "
        "{{path: {path}, repo: {repo}}}"
    ),
    "overflow.edit_many": (
        "{n} more sections describe code in this file: loom_op knowledge.covering "
        "{{path: {path}, repo: {repo}}}"
    ),
    "overflow.marks_one": (
        "  1 more marked section: loom_op knowledge.outline {{namespace: {ns}, source_uri: {uri}}}"
    ),
    "overflow.marks_many": (
        "  {n} more marked sections: loom_op knowledge.outline "
        "{{namespace: {ns}, source_uri: {uri}}}"
    ),
    # What turning a repository's own Markdown files into documents does, for the person who
    # decides (`documents_enable_effects`), and what a person is told once while they are not
    # (`documents_off_notice`), which words the effects as one more thing it does ({also}):
    # the same for every client; the agent's own instruction is served apart
    # (`DOCUMENTS_OFF_AGENT`), never in the relayed text.
    "documents_enable_effects": (
        "Turning it on {also}puts {poss_repo} Markdown in loom_search and the file hook for "
        "everyone who reads {repo}, and makes Loom's copies read-only (you edit the file and "
        "commit)."
    ),
    "documents_off_notice": (
        "Loom can mark docs in {repo} when the code they describe changes. {effects} "
    ),
    "documents_off.can_enable": "Run loom docs enable --repo {repo_arg} in your terminal.",
    "documents_off.ask_admin": "Ask an admin of {repo} to run loom docs enable --repo {repo_arg}.",
    "documents_off.agent": (
        "Don't run loom docs enable yourself or call code.repo.set_documents: only a person "
        "turns repository documents on, from their own terminal."
    ),
    # A read that left hidden passages out of the text it served (`hidden_omitted_note`).
    "hidden.omitted": (
        "{n} hidden passage{s} of the original {was_were} left out of this text; a whole-text "
        "write built on it removes them."
    ),
}

REFUSALS: dict[str, str] = {
    # `expected_revision: 0` (create only) at an address that holds a live document.
    "conflict_create_only": "Not written: a document already exists at {uri} (revision {r}).",
    # `expected_revision: N` with another revision live.
    "conflict": (
        "Not written: {uri} is at revision {r} (by {actor_label}, {written_when}); you read "
        "{expected}. Read it again (knowledge.get) and redo your edit on it."
    ),
    # As `conflict`, for a live revision whose row records no writer (a server without
    # sign-in records none).
    "conflict_no_actor": (
        "Not written: {uri} is at revision {r} (written {written_when}); you read {expected}. "
        "Read it again (knowledge.get) and redo your edit on it."
    ),
    # `expected_revision: N` at an address where nothing is live.
    "conflict_nothing_live": (
        "Not written: no document is live at {uri}; you read revision {expected}. Read it "
        "again (knowledge.get) before you write it."
    ),
    # Any `expected_revision` at a live document no write numbered (revision 0, a row older
    # than revision numbers): no value names it; a text write without one numbers it.
    "conflict_unnumbered": (
        "Not written: {uri} has no revision number yet, so expected_revision cannot name "
        "it. Read it again (knowledge.get), redo your edit on it and send it without "
        "expected_revision."
    ),
    # A text write to a repository's document by anyone but the mirror (423).
    "mirrored_from_repository": (
        "{uri} is mirrored from {repo_path} in {repo}; edit that file and commit (if you are "
        "not working in that repository, tell the user). The mark clears when the commit "
        "reaches trunk; never confirm a section you changed in an unmerged branch."
    ),
    # A confirm whose `seen_commit` is not the mark's latest commit (`{commit}` at 12
    # characters); nothing of the call was written.
    "confirm_moved_on": (
        "Not confirmed: {section} changed again in {commit}. Read that change first."
    ),
    # A confirm by a caller who cannot read a repository, source or decision of the mark
    # (403); it names none.
    "cannot_read_change": (
        "Not confirmed: you cannot read the change behind this mark. Tell the user; someone "
        "who can read it must check the section."
    ),
    # A decision confirm whose decision changed again since the version it names (409).
    "decision_changed": (
        "Not confirmed: decision {key} changed again since version {version}; it is at "
        "version {version_now}. Read it, then confirm with that version."
    ),
    # A decision confirm entry with a section (422).
    "confirm_section_not_document": (
        'confirm[{index}]: a decision mark is document level; send section "".'
    ),
    # A confirm from an agent without a note (422).
    "confirm_note_required": (
        "Not confirmed: say in note why the section still holds after the change."
    ),
    # A confirm entry whose section address names no section, or several (422).
    "confirm_section_unknown": (
        'confirm[{index}]: no single section of {uri} is addressed as "{section}"; use the '
        'heading path joined with " > ".'
    ),
    # A confirm entry that names more than one of seen_commit, seen_source, seen_decision
    # and mark_id (422): one form would be applied and the other dropped.
    "confirm_forms_combined": (
        "confirm[{index}]: send one of seen_commit, seen_source, seen_decision and mark_id; "
        "confirm each in an entry of its own."
    ),
    # A confirm entry without a 7-40 hex `seen_commit` (422).
    "confirm_seen_commit_required": (
        "confirm[{index}]: send seen_commit, the commit you read the change at."
    ),
    # knowledge.list `repo` or `order: "stale_since"` without `stale: true` (422).
    "repo_needs_stale": "repo lists a repository's stale sections: send it with stale: true.",
    "stale_since_needs_stale": (
        "order stale_since lists stale sections: send it with stale: true."
    ),
    # knowledge.list `cause` without `stale: true` (422).
    "cause_needs_stale": (
        "cause lists stale documents by what marked them: send it with stale: true."
    ),
    # knowledge.list `rests_on` that names no decision (422).
    "rests_on_invalid": (
        "rests_on takes decision:<16 hex>, <namespace>/decision:<16 hex> or "
        "memory:<namespace>/decision:<16 hex>."
    ),
    # knowledge.list `rests_on` naming a bare key over several namespaces (422).
    "rests_on_needs_namespace": (
        "rests_on: {key} names no namespace and this list reads several; write <namespace>/{key}."
    ),
    # `include_hidden` from an agent or over MCP (403).
    "include_hidden_person_only": (
        "Hidden passages are served only to a person. Work from the visible text; tell the "
        "user if you need the hidden part."
    ),
    # `hidden_visible` from an agent or over MCP (403).
    "hidden_visible_person_only": (
        "Only a person can choose which hidden passages agents read. Tell the user."
    ),
    # A write every live replica must understand, before every replica runs its migration
    # (503, retried after 30 s).
    "rollout_incomplete": (
        "Not every replica runs this version yet. Finish the rollout, then retry."
    ),
    # A `hidden_visible` entry that is not a passage the document holds now (422).
    "hidden_passage_unknown": (
        "Entry {index} of hidden_visible names no hidden passage this document holds now; "
        "read it with include_hidden."
    ),
    # A `hidden_visible` of more than `hidden_text.VISIBLE_MAX` entries (422).
    "hidden_visible_too_many": (
        "hidden_visible holds at most {limit} entries; send all_current to show every "
        "passage the document holds."
    ),
    # knowledge.ingest with both or neither of upload_id and recheck_hidden (422).
    "upload_or_recheck": (
        "Send upload_id to ingest a file, or recheck_hidden to re-check a live document; not both."
    ),
    # knowledge.ingest recheck_hidden with a field that describes an upload (422).
    "recheck_fields": (
        "A recheck keeps the live document's revision, title, tags, metadata and options: "
        "send it without {fields}."
    ),
    # A recheck of a document Loom did not extract from DOCX, HTML or PDF (422).
    "not_extracted": "Only DOCX, HTML and PDF files Loom extracted are checked for hidden text.",
    # A recheck of a document whose original is not stored (409).
    "no_original": "This document's original is not stored: it stays not checked.",
    # A download of an original that holds hidden text, by an agent or over MCP (403).
    "download_hidden": (
        "This original holds text hidden from agents; read it with knowledge.get, which "
        "leaves the hidden passages out."
    ),
    # A `derived_from` entry naming a source that is missing, unreadable, at a revision
    # above its live one, the page itself or named twice (422); `{field}` is the entry's
    # field path. One text for every case.
    "derived_from_unknown": (
        "Not written: {field} names no document you can read at that revision."
    ),
    # A `replaces` entry naming a document that is missing, in a namespace the writer
    # cannot write, malformed, the document itself or named twice (422); `{field}` is the
    # entry's field path. One text for every case.
    "replaces_unknown": "Not written: {field} names no document you can write.",
    # A built-from confirm whose `seen_source` is not the source's live revision (or its
    # last one, deleted); nothing of the call was written.
    "confirm_source_moved_on": (
        "Not confirmed: {uri} is now at revision {revision}. Read that revision first."
    ),
    "confirm_source_deleted": (
        "Not confirmed: {uri} was deleted at revision {revision}; send that revision with "
        "deleted: true."
    ),
    # A built-from confirm entry with a section (422).
    "confirm_source_section": (
        'confirm[{index}]: a page\'s built-from mark is document level: send section "".'
    ),
    # A `mark_id` confirm of a mark whose open parts still name sources (422).
    "confirm_mark_names_sources": (
        "confirm[{index}]: this mark still names sources you can read: confirm each with "
        "seen_source."
    ),
    # An agent's act on a document a person protected, or on one under a protected prefix
    # (423); `{person}` is the protector's `actor_label`.
    "document_protected": (
        "{op} refused: {uri} is protected by {person}; only a person can change it. Leave it "
        "as it is and tell the user what you would change. Don't look for another way to "
        "write it."
    ),
    # As `document_protected`, for a protector a user erasure removed or a prefix whose
    # setter it blanked: the document stays protected and the refusal names no one.
    "document_protected_no_actor": (
        "{op} refused: {uri} is protected; only a person can change it. Leave it as it is and "
        "tell the user what you would change. Don't look for another way to write it."
    ),
    # An agent's write whose `replaces` names a protected document the page does not
    # replace yet, or one under a protected prefix (423, `refused_action: "replaces"`),
    # by the entry as sent: the write's own document is not what was refused.
    "replaces_protected": (
        "{op} refused: {declared} is protected by {person}, and only a person can mark it "
        "replaced. Leave it out of replaces and tell the user what your document replaces. "
        "Don't look for another way to replace it."
    ),
    # As `replaces_protected`, under a prefix whose setter a user erasure blanked.
    "replaces_protected_no_actor": (
        "{op} refused: {declared} is protected, and only a person can mark it replaced. "
        "Leave it out of replaces and tell the user what your document replaces. Don't "
        "look for another way to replace it."
    ),
    # An agent's create of a document under a protected prefix (423).
    "prefix_protected": (
        "Not created: documents under {prefix} are protected (prefix set by {person}); tell "
        "the user what you would write. Don't look for another way to write it."
    ),
    # As `prefix_protected`, for a prefix whose setter a user erasure blanked.
    "prefix_protected_no_actor": (
        "Not created: documents under {prefix} are protected; tell the user what you would "
        "write. Don't look for another way to write it."
    ),
    # As `prefix_protected`, under the prefix '', which covers the whole namespace.
    "namespace_protected": (
        "Not created: every document in {ns} is protected (set by {person}); tell the user "
        "what you would write. Don't look for another way to write it."
    ),
    # As `namespace_protected`, for a setter a user erasure blanked.
    "namespace_protected_no_actor": (
        "Not created: every document in {ns} is protected; tell the user what you would "
        "write. Don't look for another way to write it."
    ),
    # An agent's setting change that would close marks on protected documents of a
    # namespace it reads (423); it names no document.
    "scope_protected": (
        "{op} refused: turning automatic anchors off or changing the repository here would "
        "close marks on documents a person protected in {ns}; only a person can do it. Tell "
        "the user. Don't do it yourself another way."
    ),
    # As `scope_protected`, for a namespace the caller cannot read (403): it names nothing
    # of it.
    "scope_person_only": (
        "{op} refused: this change would close marks on documents that a person protected "
        "or holds for review; only a person can make it. Tell the user. Don't do it yourself "
        "another way."
    ),
    # As `scope_protected`, for a namespace under Agent drafts (403 review_required).
    "scope_review_required": (
        "{op} refused: agent changes to the documents of {ns} need a person's review, and "
        "this setting would close their marks. Tell the user; a person can change it. Don't "
        "do it yourself another way."
    ),
    # An agent's change to a published document under Agent drafts that cannot be held as
    # a draft (403): a delete, a move, a metadata edit, a confirm, an ingest.
    "review_required": (
        "{op} refused: agent changes to published documents in {ns} need a person's review; "
        "only text edits can be held as drafts. Leave it and tell the user; a person can do "
        "it in the Library. Don't do it yourself another way."
    ),
    # An agent token, or any call not over HTTP, setting protection or protected prefixes
    # (403).
    "protection_person_only": "Only a person can change protection. Tell the user.",
    # The same, turning Agent drafts on or off.
    "policy_person_only": "Only a person can change document review. Tell the user.",
    # The same, changing a collection's document rules.
    "rules_person_only": "Only a person can change a collection's document rules. Tell the user.",
    # The same, publishing or rejecting a document draft.
    "draft_person_only": (
        "Document drafts are published or rejected by a person. Tell the user; a person can "
        "do it in the Library. Don't do it yourself another way."
    ),
    # A publish whose approved_sha256 is not the hash of the draft's title and text (409).
    "approved_sha256": (
        "This draft's title or text changed since you read it; read it again and approve "
        "what it holds."
    ),
    # A decision on a draft already decided the other way (409).
    "draft_decided": "This draft was already {state}; nothing changed.",
    # A decision on a draft a newer revision overtook (409).
    "draft_outdated": (
        "Revision {revision} was published after this draft was made; reject it or ask for a "
        "new draft."
    ),
    # A publish of a draft whose text the live revision already holds (409).
    "draft_live": (
        "Revision {revision} already holds what this draft proposes; there is nothing to "
        "publish. Reject it with a note."
    ),
    # An agent's new draft past the limits (409).
    "author_drafts_max": (
        "You hold {n} drafts waiting for review in {ns}; ask the user to review them before "
        "writing more."
    ),
    "namespace_drafts_max": (
        "{ns} holds {n} drafts waiting for review; ask the user to review them before writing more."
    ),
    # A write judged a draft before it embedded and publish under the claim (503).
    "rules_changed": (
        "{ns}'s review settings changed while this write was prepared; nothing was written. "
        "Send it again."
    ),
    # An agent's text write held as a draft (200 outcome draft); `{link}` opens it in the
    # Library.
    "draft_stored": (
        "Held as a draft for review; readers still get revision {revision}. Your next write "
        "to this document must build on this draft (expected_draft_sha256: {hash}). A person "
        "with writer role on {ns} publishes it in the Library: tell the user a draft waits: "
        "{link}."
    ),
    # `draft_stored` of a new document's draft, with nothing live at its address.
    "draft_stored_new": (
        "Held as a draft for review; readers find no document at {uri} yet. Your next write "
        "to this document must build on this draft (expected_draft_sha256: {hash}). A person "
        "with writer role on {ns} publishes it in the Library: tell the user a draft waits: "
        "{link}."
    ),
    "draft_stored_replaces": " Publishing creates {uri} and marks {old_uri} replaced.",
    "draft_stored_source": " The next sync overwrites a published edit; fix it in {source_name}.",
    # An agent's write to a document it holds an open draft of, without naming the draft
    # (200 conflict own_draft).
    "conflict_own_draft": (
        "Not written: your draft of {uri} waits for review. Read it (knowledge.get, draft: "
        '"mine"), redo your edit on it and send expected_draft_sha256.'
    ),
    # A write naming a draft that was decided or outdated (200 conflict draft_decided);
    # `{note}` is ": <the decision note>" or ''.
    "conflict_draft_decided": (
        "Not written: the draft you built on was {state}{note}. Read {uri} again "
        "(knowledge.get), redo your edit on revision {revision} and send it without "
        "expected_draft_sha256."
    ),
    # A write naming a hash no draft of its author has, while it holds no open draft (200
    # conflict draft_unknown).
    "conflict_draft_unknown": (
        "Not written: you hold no draft of {uri} with that expected_draft_sha256. Read {uri} "
        "(knowledge.get), redo your edit on revision {revision} and send it without "
        "expected_draft_sha256."
    ),
    # A person who neither set the protection nor administers the namespace removing it.
    "protection_owner": ("Only {person} or an admin of {ns} can remove this protection; ask them."),
    # As `protection_owner`, for a protector a user erasure removed.
    "protection_owner_no_actor": "Only an admin of {ns} can remove this protection; ask them.",
    # Protecting a repository's document (409): it is read-only in Loom already.
    "protect_repository_document": (
        "{uri} is already read-only in Loom except to the repository mirror; protect "
        "{repo_path} in the repository instead."
    ),
    # An agent's write whose namespace's review rules could not be read (503).
    "rules_unread": ("Could not read {ns}'s review settings; nothing was written. Retry in {n} s."),
    # As `rules_unread`, naming no namespace: a setting change's scope may hold one the
    # caller cannot read.
    "rules_unread_many": (
        "Could not read the review settings of the namespaces this change reaches; nothing "
        "was changed. Retry in {n} s."
    ),
    # namespace.get's note to a person whose session token writes as a person in a
    # namespace holding protection or Agent drafts.
    "person_token_rules": (
        "This session's Loom token writes as a person ({subject}): document protection and "
        "Agent drafts in {ns} do not hold its writes. Use a coding-agent token (Settings › "
        "Tokens) so they apply."
    ),
}

_WORKER_PREFIX = "worker:"


def actor_label(actor: str) -> str:
    """How a note names a writer (`server.memory.app.provenance.writer_actor`): `dana
    (person)` for `human:dana`, `ci-bot (agent)` for `process:ci-bot` and any other
    token's actor, what a source's refusal calls a Loom worker that owns its documents'
    source fields, `Loom (<name>)` for another worker; '' for none, and for the
    `<erased>` a user erasure writes in place of the user."""
    if not actor or actor == ERASED:
        return ""
    if actor in SOURCE_METADATA_OWNERS:
        return SOURCE_METADATA_OWNERS[actor]
    if actor.startswith(_WORKER_PREFIX):
        return TEMPLATES["actor.worker"].format(name=actor.removeprefix(_WORKER_PREFIX))
    if review_policy.is_person(actor):
        return TEMPLATES["actor.person"].format(name=actor.removeprefix(trust.HUMAN_PREFIX))
    return TEMPLATES["actor.agent"].format(name=actor.removeprefix(trust.PROCESS_PREFIX))


def written_when(at: datetime | None) -> str:
    """`2026-12-12 10:04 UTC` for a time stored in UTC (naive) or with an offset; '' for
    none."""
    if at is None:
        return ""
    utc = at.astimezone(UTC) if at.tzinfo is not None else at
    return TEMPLATES["written_when"].format(at=utc)


def conflict_note(source_uri: str, current: DocumentCurrent, *, expected: int) -> str:
    """The sentence of a write that stored nothing because `current`, the live document,
    is not the revision it named (`expected`, 0 for create only)."""
    label = actor_label(current.actor)
    if current.written_at is None:  # nothing live: a live revision has its write time
        key = "conflict_nothing_live"
    elif current.revision == 0:
        key = "conflict_unnumbered"
    elif expected == 0:
        key = "conflict_create_only"
    else:
        key = "conflict" if label else "conflict_no_actor"
    return REFUSALS[key].format(
        uri=source_uri,
        r=current.revision,
        actor_label=label,
        written_when=written_when(current.written_at),
        expected=expected,
    )


def hidden_omitted_note(n: int) -> str:
    """The sentence of a read that left `n` hidden passages out of its text; '' for 0."""
    if not n:
        return ""
    return TEMPLATES["hidden.omitted"].format(
        n=n, s="" if n == 1 else "s", was_were="was" if n == 1 else "were"
    )


def refusal_text(code: str, **fields: Any) -> str:
    """The refusal `code` filled with `fields`; a field it names and `fields` lacks raises
    KeyError."""
    return REFUSALS[code].format_map(fields)


_OPTIONAL = re.compile(r"\[([^\[\]]*)\]")
_NAMES = re.compile(r"\{(\w+)")


def _fill(key: str, **fields: Any) -> str:
    """TEMPLATES[key] filled with `fields`, each `[...]` part dropped unless every value it
    names is set."""

    def part(m: re.Match[str]) -> str:
        return m.group(1) if all(fields[n] for n in _NAMES.findall(m.group(1))) else ""

    return _OPTIONAL.sub(part, TEMPLATES[key]).format_map(fields)


def _c(commit: str) -> str:
    return commit[:COMMIT_CHARS]


# ---- Served marks: what a reader is told of a document's marks (marks_read.served) ----


@dataclass(frozen=True)
class ServedPlace:
    path: str
    name: str
    start_line: int
    end_line: int


@dataclass(frozen=True)
class ServedClose:
    at: datetime
    how: str
    by: str
    by_kind: str
    by_channel: str
    note: str
    revision: int
    commit: str  # '' for a caller who cannot read the part's repository
    commit_author: str
    replaced_by: ServedReplacer | None = None  # `replaced`: the document whose link closed it


@dataclass(frozen=True)
class ServedSource:
    """A source a page was built from, as one reader may know of it: unreadable leaves out
    its namespace, address, title and revisions."""

    readable: bool
    state: str  # live | revised | deleted | gone | returned
    namespace: str
    source_uri: str
    display: str  # the address, with its namespace when not the page's
    title: str
    revision: int
    revision_now: int


@dataclass(frozen=True)
class ServedReplacer:
    """The live document that replaces a document, as one reader may know of it:
    unreadable leaves out its namespace, address and title."""

    readable: bool
    namespace: str = ""
    source_uri: str = ""
    display: str = ""  # the address, with its namespace when not the replaced document's
    title: str = ""


def replaced_line(replacer: ServedReplacer) -> str:
    """What a replaced document's hit says of the document that replaces it."""
    if not replacer.readable:
        return TEMPLATES["replaced.unreadable"]
    named = f"[{replacer.display}] {replacer.title}".rstrip()
    return TEMPLATES["replaced.readable"].format(named=named)


def link_warning_text(w: LinkWarning) -> str:
    """Why a frontmatter replaces entry was stored but not linked, in one sentence."""
    if w.code == "limit_exceeded":
        return TEMPLATES["link_warning.limit_exceeded"].format(max=REPLACES_MAX)
    if w.code == "replaces_unknown" and w.detail == UNVERIFIED:
        return TEMPLATES["link_warning.replaces_unverified"].format(key=w.key, declared=w.declared)
    return TEMPLATES[f"link_warning.{w.code}"].format(
        key=w.key, declared=w.declared, detail=w.detail
    )


@dataclass(frozen=True)
class ServedPart:
    key: str
    kind: str
    channel: str
    declared: str
    declared_in: str
    repo_id: str  # the part's repository ('' for a source)
    code_namespace: str  # its trunk code namespace; '' for a caller who cannot read it
    change_readable: bool  # the caller reads the part's repository
    state: str
    change_kind: str
    open: bool
    # '' and None for a caller who cannot read the part's repository
    anchored_commit: str
    first_commit: str
    latest_commit: str
    latest_author: str
    place: ServedPlace | None
    was: ServedPlace | None
    opened_at: datetime
    returned_at: datetime | None
    closed: ServedClose | None
    source: ServedSource | None = None  # a built-from part's source


@dataclass(frozen=True)
class ServedMark:
    """One mark as one reader is told it: an open one, or an episode of a history."""

    mark_id: str
    cause: Literal["code", "source", "decision"]
    section_key: str
    section: str  # the section's address; '' for the document level
    section_path: tuple[str, ...]
    repo_ids: tuple[str, ...]  # the repositories of its open parts
    code_namespaces: tuple[str, ...]
    # parallel to repo_ids: the display name to a reader, else the reference the
    # document declares (marks_read.declared_label)
    repo_labels: tuple[str, ...]
    worst_state: str
    demotes: bool
    sorts_last: bool
    change_readable: bool  # the caller reads every part's repository
    # '' unless change_readable
    first_commit: str
    latest_commit: str
    latest_commit_author: str
    section_sha256: str
    opened_at: datetime
    changed_at: datetime
    parts: tuple[ServedPart, ...]
    # every open changed part is a body change its repository labels instead of demoting
    body_label: bool
    # how a closed episode closed; None while open
    closed: ServedClose | None = None
    sources_total: int = 0  # a built-from mark: the page's live sources

    @property
    def open_parts(self) -> list[ServedPart]:
        return [p for p in self.parts if p.open]


@dataclass(frozen=True)
class CheckView:
    """One repository's check state as a note needs it."""

    # the display name to a reader, else the reference the document declares
    repo_label: str
    state: str
    reason: str
    # '' and 0 for a caller who cannot read the repository
    checked_commit: str
    lag_s: int
    error: str
    documents_off: bool
    anchored: bool  # the trunk holds a live anchor
    repo_id: str
    readable: bool
    # owner/name, trunk code namespace and indexed head; '' for a caller who cannot read
    # the repository
    name: str = ""
    code_namespace: str = ""
    indexed_head: str = ""


# ---- Where a section is ----

_HEADING_PART = " › {heading_path}"


def location(owner: TextOwner, *, source_uri: str, title: str, section_path: Sequence[str]) -> str:
    """How a line names a section: `docs/specs/auth.md › Token validation` for a
    repository's document, else `[source_uri] Title › Heading`; the heading part is left
    out for the document level and the preamble (an empty `section_path`). Filled without
    `_fill`, whose `[...]` would take the address's brackets for an optional part."""
    if owner.kind == "repository":
        key, fields = "hook.location_repository", {"repo_path": owner.repo_path or source_uri}
    else:
        key, fields = "hook.location", {"source_uri": source_uri, "title": title}
    template = TEMPLATES[key]
    if not section_path:
        template = template.replace(_HEADING_PART, "")
    if key == "hook.location" and not title:
        template = template.replace(" {title}", "")
    return template.format_map({**fields, "heading_path": ALT_SEPARATOR.join(section_path)})


# ---- Where the text is fixed ----


def write_mode(owner: TextOwner, verdict: ReaderVerdict = "publish") -> WriteMode:
    """How a reader changes a document of `owner` under the review `verdict` it would
    get: a repository's document only in its repository, whatever the verdict."""
    if owner.kind == "repository":
        return "repository"
    return _MODES[owner.kind][verdict]


_MODES: dict[str, dict[str, WriteMode]] = {
    # review_required reads as protected: knowledge.upsert drafts rather than refuses
    "loom": {
        "publish": "publish",
        "draft": "draft",
        "locked": "protected",
        "review_required": "protected",
    },
    "source": {
        "publish": "source",
        "draft": "source_draft",
        "locked": "source_protected",
        "review_required": "source_protected",
    },
    # an ingest is never held as a draft: the policy refuses an agent's upload
    "file": {
        "publish": "file",
        "draft": "file_refused",
        "locked": "file_protected",
        "review_required": "file_refused",
    },
}


def _owner_fields(owner: TextOwner) -> dict[str, str]:
    return {
        "repo_path": owner.repo_path,
        "repo": owner.repo_name or owner.repo,
        "source_name": owner.source_name or NO_SOURCE_NAME,
    }


def fix_clause(owner: TextOwner, mode: WriteMode, *, draft_clears: bool) -> str:
    """Where a reader fixes a marked section: leave it to the waiting draft that already
    changes it, else by write mode."""
    if draft_clears:
        return LEAVE_DRAFT
    return TEMPLATES[f"fix.{mode}"].format_map(_owner_fields(owner))


def get_line(owner: TextOwner, mode: WriteMode, *, revision: int) -> str:
    """knowledge.get's line on how to change the document: the revision to send as
    `expected_revision`, or where its text is owned. A live revision no write numbered
    (0) is named by no value, so its writer sends none."""
    key = "get.unnumbered" if mode == "publish" and revision == 0 else f"get.{mode}"
    return TEMPLATES[key].format_map({**_owner_fields(owner), "revision": revision})


# ---- A marked section's note ----


def _anchor(p: ServedPart) -> str:
    """The anchor as a note names it: where it was written against, else as declared."""
    if p.kind == "symbol":
        name = p.was.name if p.was and p.was.name else p.declared.removeprefix("#")
    elif p.kind == "file":
        name = p.was.path if p.was else p.declared
    else:
        name = p.declared
    return f"`{name}`"


def _now_at(p: ServedPart) -> str:
    """Where the part's code is now, when not where it was anchored; '' otherwise."""
    if p.place is None or p.place == p.was:
        return ""
    if p.kind != "symbol":
        return f"`{p.place.path}`"
    lines = f":{p.place.start_line}-{p.place.end_line}" if p.place.start_line > 0 else ""
    return f"`{p.place.name}` at {p.place.path}{lines}"


def _edit(p: ServedPart) -> str:
    """The edit that drops a part whose code is gone, by how it was declared."""
    if p.channel == "automatic":
        name = p.was.name if p.was and p.was.name else p.declared.removeprefix("#")
        return TEMPLATES["edit.automatic"].format(name=name)
    if p.channel == "frontmatter":
        key = "edit.frontmatter_symbol" if p.kind == "symbol" else "edit.frontmatter_path"
        return TEMPLATES[key].format(declared_in=p.declared_in, declared=p.declared)
    return TEMPLATES["edit.inline"].format(declared=p.declared)


def _changed_part(p: ServedPart) -> str:
    return _fill(
        "hit.changed_part",
        a=_anchor(p),
        signature_or_body=p.change_kind or "body",
        n_at=_now_at(p),
        c_anchored=_c(p.anchored_commit),
        c=_c(p.latest_commit),
    )


def _gone_part(p: ServedPart) -> str:
    return _changed_part(p) if p.state == "changed" else _edit(p)


def _code_group(parts: Sequence[tuple[ServedPart, ServedMark]], n: int, fix: str) -> str:
    """The note of the changed, unresolved and missing parts, worst first, worded by the
    worst state; `n` parts past the named ones."""
    first, second = parts[0][0], parts[1][0] if len(parts) > 1 else None
    if first.state == "changed" and all(m.body_label for _, m in parts):
        return _fill(
            "hit.changed_body",
            a1=_anchor(first),
            c=_c(first.latest_commit),
            n_at=_now_at(first),
            a2=_anchor(second) if second else "",
            n=n,
            fix=fix,
        )
    if first.state == "changed":
        return _fill(
            "hit.changed",
            p1=_changed_part(first),
            p2=_changed_part(second) if second else "",
            n=n,
            fix=fix,
        )
    return _fill(
        "hit.missing" if first.state == "missing" else "hit.unresolved",
        a=_anchor(first),
        c=_c(first.latest_commit),
        edit1=_gone_part(first),
        edit2=_gone_part(second) if second else "",
        n=n,
        fix=fix,
    )


def _moved_link(p: ServedPart) -> dict[str, Any]:
    """A moved part as `code_change.moved_note` reads a memory's relocated link."""
    place, was = p.place, p.was
    assert place is not None and was is not None
    return {
        "path": place.path,
        "symbol": place.name,
        "start_line": place.start_line,
        "end_line": place.end_line,
        "was_path": was.path,
        "was_symbol": was.name,
    }


_RANK = code_change.STATE_RANK
# a built-from mark's lead source: deleted, then revised, then one no longer available
_SOURCE_LEAD = {"deleted": 0, "revised": 1, "gone": 2}


def _source_form(p: ServedPart) -> tuple[str, dict[str, Any]]:
    """How one changed source of a page is worded, as its reader may know of it: the
    template's last key segment and its fields."""
    src = p.source
    if p.state == "gone" or src is None:
        return "gone", {}
    state = "deleted" if p.state == "deleted" else "revised"
    if not src.readable:
        return f"{state}_unread", {}
    return state, {"display": src.display, "now": src.revision_now, "used": src.revision}


def source_clause(p: ServedPart, *, more: int = 0) -> str:
    """What one changed source of a page says; `more` other parts count as `+N more`
    before its closing check."""
    form, fields = _source_form(p)
    return _fill(f"source.{form}", more=more, **fields)


def _source_group(src: Sequence[tuple[ServedPart, ServedMark]], later: int) -> str:
    """The note of a page's changed sources: the one, or how many of how many and the
    first; `later` parts of later groups count as `+N more`."""
    if len(src) == 1:
        return source_clause(src[0][0], more=later)
    form, fields = _source_form(src[0][0])
    first = TEMPLATES[f"source.first.{form}"].format(**fields)
    total = max(src[0][1].sources_total, len(src))
    return _fill("source.several", total=total, n=len(src), first=first, more=later)


def _sources_back(back: Sequence[tuple[ServedPart, ServedMark]]) -> str:
    """The note of sources back to the text the page was built from: the first its reader
    can read, the others as `+N more`; '' when they can read none."""
    shown = [p.source for p, _ in back if p.source is not None and p.source.readable]
    return _fill("source.returned", display=shown[0].display, n=len(back) - 1) if shown else ""


def _source_order(x: tuple[ServedPart, ServedMark]) -> tuple[int, str]:
    src = x[0].source
    return (_SOURCE_LEAD[x[0].state], src.display if src else "")


def _lead(parts: Sequence[tuple[ServedPart, ServedMark]], fix: str) -> str:
    """The first non-empty group, in the order code changes, changed sources, moves, code
    returns, source returns; the parts past its first NAMED and every later group's count
    as `+N more`. A returned part is no alarm: alone it says the code or the source is
    back."""
    code = sorted(
        (x for x in parts if x[0].state in ("changed", "unresolved", "missing")),
        key=lambda x: -_RANK[x[0].state],
    )
    src = sorted((x for x in parts if x[0].state in _SOURCE_LEAD), key=_source_order)
    moved = [x for x in parts if x[0].state == "moved" and x[0].place and x[0].was]
    returned = [x for x in parts if x[0].state == "returned"]
    back = [x for x in returned if x[1].cause == "code"]
    src_back = [x for x in returned if x[1].cause == "source"]
    groups = [g for g in (code, src, moved, back, src_back) if g]
    if not groups:
        return ""
    lead, later = groups[0], sum(len(g) for g in groups[1:])
    n = max(len(lead) - NAMED, 0) + later
    if lead is code:
        return _code_group(code, n, fix)
    if lead is src:
        return _source_group(src, later)
    if lead is moved:
        note = code_change.moved_note([_moved_link(p) for p, _ in moved[:NAMED]])
        return TEMPLATES["hit.moved"].format(moved_note=note + (f"; +{n} more" if n else ""))
    if lead is back:
        a2 = _anchor(back[1][0]) if len(back) > 1 else ""
        return _fill("hit.returned", a1=_anchor(back[0][0]), a2=a2, n=n)
    return _sources_back(src_back)


def reason_words(state: str, reason: str) -> str:
    """Why a repository is not checked, in words; '' when it is."""
    if state == "checked":
        return ""
    return TEMPLATES[f"reason.{reason}" if state == "not_checked" else f"reason.{state}"]


def _not_checked(check: CheckView) -> str:
    reason = reason_words(check.state, check.reason)
    if check.checked_commit:
        return TEMPLATES["hit.not_checked_since"].format(c=_c(check.checked_commit), reason=reason)
    return TEMPLATES["hit.not_checked"].format(reason=reason)


def _clauses(
    marks: Sequence[ServedMark],
    checks: Sequence[CheckView],
    owner: TextOwner,
    mode: WriteMode,
    draft_clears: bool,
) -> list[str]:
    """The bracketed clauses of a note: a repository not checked, a change the caller
    cannot read (whose parts are then left out), and what changed."""
    out: list[str] = []
    unchecked = [c for c in checks if c.state != "checked"]
    if unchecked:
        out.append(_not_checked(unchecked[0]))
    code = [m for m in marks if m.cause == "code"]
    if any(not m.change_readable for m in code):
        out.append(TEMPLATES["hit.unreadable"])
    parts = [(p, m) for m in code if m.change_readable for p in m.open_parts]
    parts += [(p, m) for m in marks if m.cause == "source" for p in m.open_parts]
    lead = _lead(parts, fix_clause(owner, mode, draft_clears=draft_clears))
    if lead:
        out.append(f" ({lead})")
    return out


def _label(marks: Sequence[ServedMark], checks: Sequence[CheckView]) -> str:
    """The section's code state as its note's label: `unknown` when a repository is not
    checked, else its worst open part's; '' when every part is back (it reads fresh)."""
    if any(c.state != "checked" for c in checks):
        return TEMPLATES["hit.label"].format(state="unknown")
    states = [p.state for m in marks if m.cause == "code" for p in m.open_parts]
    alarms = [s for s in states if s in _RANK and s != "returned"]
    return TEMPLATES["hit.label"].format(state=max(alarms, key=_RANK.__getitem__)) if alarms else ""


def hit_note(
    marks: Sequence[ServedMark],
    checks: Sequence[CheckView],
    *,
    owner: TextOwner,
    mode: WriteMode,
    draft_clears: bool,
    replaced_by: ServedReplacer | None = None,
) -> str:
    """A search hit's note, with its leading space: the document that replaces this one
    first, then the code state label, what changed, where to fix the text and what to
    check; '' when nothing applies. `marks` are the open marks that apply to the hit,
    already served to its reader; `checks` the repositories of its section's anchors and
    marks; `replaced_by` the live document that replaces it."""
    lead = f" ({replaced_line(replaced_by)})" if replaced_by is not None else ""
    clauses = _clauses(marks, checks, owner, mode, draft_clears)
    return lead + (_label(marks, checks) + "".join(clauses) if clauses else "")


def _bare(clause: str) -> str:
    return clause.removeprefix(" (").removesuffix(")")


def mark_note(
    mark: ServedMark,
    check: CheckView | None,
    *,
    owner: TextOwner,
    mode: WriteMode,
    draft_clears: bool,
) -> str:
    """One mark's note as `hit_note` words it, without the label and the brackets."""
    clauses = _clauses([mark], [check] if check else [], owner, mode, draft_clears)
    return "; ".join(_bare(c) for c in clauses)


def trust_class(mark: ServedMark) -> TrustClass:
    """How a list counts the mark: possibly stale when it ranks its section lower, else a
    body change its repository labels, else code moved, else back (every open part
    returned: counted nowhere). A decision mark is always possibly stale."""
    if mark.cause == "decision" or mark.demotes:
        return "possibly_stale"
    states = {p.state for p in mark.open_parts}
    if "changed" in states:
        return "code_changed_body"
    return "code_moved" if "moved" in states else "back"


def cannot_check_note(mark: ServedMark) -> str:
    """Who can check a mark whose change the caller cannot read, naming each repository
    as the caller may see it; '' when the caller reads it all."""
    if mark.change_readable:
        return ""
    if mark.cause in ("source", "decision"):
        return TEMPLATES[f"cannot_check.{mark.cause}"]
    unread = {p.repo_id for p in mark.parts if not p.change_readable}
    labels = [
        label for rid, label in zip(mark.repo_ids, mark.repo_labels, strict=True) if rid in unread
    ]
    return TEMPLATES["cannot_check.code"].format(repos=", ".join(labels or [UNREADABLE_REPOSITORY]))


_FIRST_CLAUSE = {
    "changed": TEMPLATES["hit.changed"].partition(":")[0],
    "missing": TEMPLATES["hit.missing"].partition(",")[0],
    "unresolved": TEMPLATES["hit.unresolved"].partition(",")[0],
}


def synth_stale_line(mark: ServedMark) -> str:
    """The line a synthesis window carries before a section with a demoting mark: the
    first clause of its note (its worst open code part's, as `_lead` orders them) and the
    commit that marked it; for a page built from other documents, its first changed
    source; for a document resting on decisions, that one changed."""
    if mark.cause == "decision":
        return TEMPLATES["synth_stale_decision"]
    if mark.cause == "source":
        changed = sorted(
            ((p, mark) for p in mark.open_parts if p.state in _SOURCE_LEAD), key=_source_order
        )
        what = source_clause(changed[0][0]) if changed else _fill("source.gone", more=0)
        return TEMPLATES["synth_stale_source"].format(what_changed=what)
    first = max(
        (p for p in mark.open_parts if p.state in _FIRST_CLAUSE),
        key=lambda p: _RANK[p.state],
        default=None,
    )
    clause = _FIRST_CLAUSE[first.state if first else "changed"]
    what_changed = clause.format(a=_anchor(first) if first else "")
    if not mark.latest_commit:  # a repository the caller cannot read
        return TEMPLATES["synth_stale_unread"].format(what_changed=what_changed)
    return TEMPLATES["synth_stale"].format(what_changed=what_changed, c=_c(mark.latest_commit))


def _read(item: Any, name: str) -> Any:
    return item.get(name) if isinstance(item, Mapping) else getattr(item, name, None)


def once_per_reply(hits: Iterable[Any]) -> str:
    """What a reply says once of the knowledge hits it serves (each a model or its dump):
    that a code state describes the repository as indexed, and that a mark a branch
    already fixes clears at the merge when a repository document's section is marked;
    '' when no hit names code."""
    served = list(hits)
    said: list[str] = []
    if any(str(_read(h, "code_state") or "") in _RANK for h in served):
        said.append(TEMPLATES["once.indexed"])
    if any(
        _read(_read(h, "text_owner") or {}, "kind") == "repository" and _read(h, "stale_anchors")
        for h in served
    ):
        said.append(BRANCH_FIX_ONCE)
    return " ".join(said)


# ---- Check state ----


def _lag(seconds: int) -> str:
    minutes = seconds // 60
    return f"{minutes} min" if minutes < 120 else f"{seconds // 3600} h"


def _state_line(check: CheckView) -> str:
    fields = {
        "repo": check.repo_label,
        "c": _c(check.checked_commit),
        "lag": _lag(check.lag_s),
        "error": check.error,
        "reason": reason_words(check.state, check.reason),
    }
    if check.state in ("not_checked", "backfilling"):
        return TEMPLATES[f"check.{check.state}"].format_map(fields)
    line = TEMPLATES[f"check.{check.state}" + ("" if check.readable else "_unread")].format_map(
        fields
    )
    level = check.state == "checked" and check.readable and check.lag_s == 0
    return line + _LEVEL if level else line


def check_line(check: CheckView) -> str:
    """A repository's check state in one line, the only wording of it: with its own
    Markdown off, that line alone when its trunk holds no anchor, else after the state."""
    if not check.documents_off:
        return _state_line(check)
    off = TEMPLATES["check.documents_off"].format(
        repo=check.repo_label, repo_arg=shlex.quote(check.repo_label)
    )
    return f"{_state_line(check)}; {off}" if check.anchored else off


def mine_none(namespaces: Sequence[str]) -> str:
    """Why a `mine` list lists nothing."""
    return TEMPLATES["mine_none"].format(namespaces=", ".join(namespaces))


# ---- Anchor warnings ----


def _warning_form(w: AnchorWarning) -> tuple[str, dict[str, str]]:
    declared, detail = w.declared, w.detail
    if w.code == "bad_syntax":
        if detail == "loom-repo":
            return "warning.bad_loom_repo", {"declared": declared}
        return "warning.bad_syntax", {"declared": declared, "detail": detail}
    if w.code == "limit_exceeded":
        return "warning.limit_exceeded", {"detail": detail}
    if w.code == "glob_matches_nothing":
        if detail == "repositories":
            return "warning.glob_matches_nothing_repos", {"declared": declared}
        if detail == "ambiguous_repositories":
            return "warning.glob_ambiguous_repositories", {"declared": declared}
        return "warning.glob_matches_nothing", {"declared": declared, "c": _c(detail)}
    if w.code == "repository_unknown":
        if declared:
            return "warning.repository_unknown", {"declared": declared}
        return "warning.repository_unknown_default", {}
    if w.code == "symbol_unresolved":
        if detail == "ambiguous_repositories":
            return "warning.symbol_ambiguous_repositories", {"declared": declared}
        reason, _, head = detail.partition("@")
        key = "warning.symbol_ambiguous" if reason == "ambiguous" else "warning.symbol_not_found"
        return key, {"declared": declared, "c": _c(head)}
    return "warning.no_repository_scope", {}


def warning_text(w: AnchorWarning, *, with_commit: bool = True) -> str:
    """What is wrong with one anchor (or the document's anchors), in one sentence;
    `with_commit` False leaves out the commit its detail names, for a caller who does not
    read every repository of the document's scope."""
    key, fields = _warning_form(w)
    if not with_commit and "c" in fields:
        fields["c"] = ""
    return _fill(key, **fields)


def warnings_note(warnings: Sequence[AnchorWarning]) -> str:
    """The sentence of a write stored with anchors it could not track: how many, and the
    first; '' for none."""
    if not warnings:
        return ""
    n = len(warnings)
    return _fill(
        "warnings_note",
        n=n,
        s="" if n == 1 else "s",
        is_are="is" if n == 1 else "are",
        first=warning_text(warnings[0]),
        more=n - 1,
    )


# ---- The file hook (memory.for_file's documents) ----


def anchor_phrase(kind: str, declared: str) -> str:
    """What a covering row's line says of its anchor: the symbol it describes (the
    declared name after `#`), the file, or the glob as declared."""
    if kind == "symbol":
        return TEMPLATES["hook.anchor_symbol"].format(name=declared.rpartition("#")[2])
    if kind == "file":
        return TEMPLATES["hook.anchor_file"]
    return TEMPLATES["hook.anchor_glob"].format(declared=declared)


@dataclass(frozen=True)
class HookLines:
    line: str  # hook.line
    short_line: str  # hook.short_line
    pointer: str  # where to read the section: the checkout, else a knowledge.outline call
    note: str  # hook.note when the section is marked, else ''


@dataclass(frozen=True)
class HookRow:
    """What a covering row's lines are built from."""

    location: str
    owner: TextOwner
    mode: WriteMode
    anchor_kind: str
    anchor_declared: str
    actor: str  # the writer of the section's revision
    namespace: str
    source_uri: str
    section_path: tuple[str, ...]
    served: tuple[ServedMark, ...]  # the open marks that apply to the section
    checks: tuple[CheckView, ...]


def _pointer(row: HookRow) -> str:
    if row.owner.kind == "repository":
        return TEMPLATES["hook.pointer_repository"].format(location=row.location)
    return TEMPLATES["hook.pointer"].format(
        ns=json_literal(row.namespace),
        uri=json_literal(row.source_uri),
        path=json_literal(list(row.section_path)),
    )


def hook_row_lines(row: HookRow) -> HookLines:
    """A covering row as the hook prints it. The line names the writer when an agent
    wrote the section, so agent-written text is never anonymous; the note is the hit
    note without its leading space (a covering row's reader reads its repository)."""
    by_agent = row.actor and marks_domain.actor_kind(row.actor) == "agent"
    note = hit_note(row.served, row.checks, owner=row.owner, mode=row.mode, draft_clears=False)
    return HookLines(
        line=_fill(
            "hook.line",
            location=row.location,
            anchor_phrase=anchor_phrase(row.anchor_kind, row.anchor_declared),
            author=actor_label(row.actor) if by_agent else "",
        ),
        short_line=short_line(row.location),
        pointer=_pointer(row),
        note=TEMPLATES["hook.note"].format(note=note.lstrip()) if note else "",
    )


def short_line(location: str) -> str:
    """A row's or a mark's line once the session's document budget is spent."""
    return TEMPLATES["hook.short_line"].format(location=location)


def hook_substituted(location: str) -> str:
    """The label above a text shown in place of nearer sections' that are marked."""
    return TEMPLATES["hook.substituted"].format(location=location)


def documents_header(path: str) -> str:
    return TEMPLATES["hook.documents_header"].format(path=path)


def marks_header(path: str) -> str:
    return TEMPLATES["hook.marks_header"].format(path=path)


def mark_line(location: str, note: str) -> str:
    return TEMPLATES["hook.mark_line"].format(location=location, note=note)


def edit_line(location: str, symbol: str, owner: TextOwner, mode: WriteMode) -> str:
    """The line before an edit of code a section describes: what the change asks of the
    section, by write mode."""
    head = TEMPLATES["edit.head"].format(location=location, symbol=symbol)
    return head + TEMPLATES[f"edit.{mode}"].format_map(_owner_fields(owner))


def edit_line_short(location: str, symbol: str) -> str:
    """The edit line once the session's document budget is spent."""
    return TEMPLATES["edit.short"].format(location=location, symbol=symbol)


@dataclass(frozen=True)
class CheckoutLines:
    """What the hook may say of a marked repository section once it compares the
    checkout's copy: the lines it chooses among and what it compares them by."""

    marking_commit: str  # the mark's latest commit: is it in the checkout?
    gone_names: tuple[str, ...]  # names whose citation keeps the mark open after the merge
    changes: str
    still_names: Mapping[str, str]  # gone name -> its line
    predates: str


def _gone(p: ServedPart) -> tuple[str, str] | None:
    """(the gone name, the edit that drops it) of an open code part whose name no longer
    resolves on trunk; None for one whose name still does."""
    if p.state in ("missing", "unresolved"):
        if p.channel == "automatic":
            name = p.was.name if p.was and p.was.name else p.declared
        else:
            name = p.declared.rpartition("#")[2] if p.kind == "symbol" else p.declared
        return name, _edit(p)
    was, place = p.was, p.place
    if p.state in ("moved", "changed") and was and place and was.name and place.name != was.name:
        return was.name, TEMPLATES["edit.renamed"].format(was=was.name, name=place.name)
    return None


def checkout_lines(location: str, mark: ServedMark, *, note: str) -> CheckoutLines:
    """The checkout lines of `mark` on the section at `location`; `note` is the mark's
    own note (`MarkOut.note`)."""
    gone: dict[str, str] = {}
    for p in mark.open_parts:
        found = _gone(p) if mark.cause == "code" else None
        if found is not None and found[0] not in gone:
            gone[found[0]] = found[1]
    return CheckoutLines(
        marking_commit=mark.latest_commit,
        gone_names=tuple(gone),
        changes=TEMPLATES["checkout.changes"].format(location=location),
        still_names={
            name: TEMPLATES["checkout.still_names"].format(location=location, name=name, edit=e)
            for name, e in gone.items()
        },
        predates=TEMPLATES["checkout.predates"].format(
            location=location, c=_c(mark.latest_commit), note=note
        ),
    )


def _call(path: str, repo: str) -> dict[str, str]:
    """A knowledge.covering call's values, JSON-quoted."""
    return {"path": json_literal(path), "repo": json_literal(repo)}


def overflow_line(n: int, path: str, repo: str, *, edit: bool) -> str:
    """The ready-to-run call for the `n` covering sections a part leaves out: the
    documents block's (`edit=False`) or an edit line's. `repo` is the display name."""
    key = ("overflow.edit_" if edit else "overflow.") + ("one" if n == 1 else "many")
    return TEMPLATES[key].format(n=n, **_call(path, repo))


def overflow_template(path: str, repo: str) -> str:
    """The edit line's overflow for more than one section, with the literal `{n}` the
    plugin fills."""
    return TEMPLATES["overflow.edit_many"].format(n="{n}", **_call(path, repo))


def marks_overflow_line(n: int, namespace: str, source_uri: str) -> str:
    """The ready-to-run call for the `n` marks of a document the marks part leaves out."""
    key = "overflow.marks_one" if n == 1 else "overflow.marks_many"
    return TEMPLATES[key].format(n=n, ns=json_literal(namespace), uri=json_literal(source_uri))


def _documents_fields(repo: str, *, also: str = "") -> dict[str, str]:
    """`repo` (a display name) as the documents sentences print it: as is, possessive
    (`widgets'`, `payments-svc's`), and quoted for a shell command; `also` words the
    effects as one more thing turning it on does."""
    poss = f"{repo}'" if repo.endswith("s") else f"{repo}'s"
    return {"repo": repo, "poss_repo": poss, "repo_arg": shlex.quote(repo), "also": also}


def documents_enable_effects(repo: str) -> str:
    """What turning on the repository's own Markdown files as documents does, for the
    person who decides."""
    return TEMPLATES["documents_enable_effects"].format_map(_documents_fields(repo))


def documents_off_notice(repo: str, *, can_enable: bool) -> str:
    """What a person is told once of a repository whose Markdown files are not
    documents: the same text for every client, with no instruction to an agent
    (`DOCUMENTS_OFF_AGENT` is served apart). `repo` is the display name."""
    fields = _documents_fields(repo, also="also ")
    effects = TEMPLATES["documents_enable_effects"].format_map(fields)
    tail = "documents_off.can_enable" if can_enable else "documents_off.ask_admin"
    notice = TEMPLATES["documents_off_notice"].format(repo=repo, effects=effects)
    return notice + TEMPLATES[tail].format_map(fields)


DOCUMENTS_OFF_AGENT = TEMPLATES["documents_off.agent"]
