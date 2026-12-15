"""`loom docs`: Loom's documents from a terminal, with the stored session (`loom login`).
`loom knowledge`, in the server package, manages their sources and schema checks;
`loom docs` needs only the SDK and reaches any server you signed in to.

  loom docs ls docs/adr/
  loom docs cat docs/adr/0001.md --lines 10:40 -n
  loom docs grep -i 'token validation' docs/
  loom docs search 'token validation' --since 2026-12-01
  loom docs stale --repo widgets
  loom docs covering src/auth/token.ts
  loom docs covering --changed
  loom docs confirm docs/specs/auth.md --repo widgets --section 'Token validation' \\
      --seen a1b2c3d4e5f6 --note "the change kept the token check"
  loom docs enable --repo widgets
  loom docs recheck-hidden --namespace team --apply
  loom docs check --changed
  loom docs drafts
  loom docs publish --row 1
  loom docs deleted docs/

Every command acts in `--namespace` (default: the first namespace of your token, as
`loom call` reads it). `--repo` names a repository by its code namespace, owner/name,
host/owner/name, remote URL or id. A document is its source_uri, its
`knowledge:<namespace>/<source_uri>` address, or with `--repo` its path in the
repository; with neither `--namespace` nor `--repo`, a file of the current checkout is
that repository's document when the checkout's origin is a repository this server
indexes.

What the server did not apply or could not read is printed on standard error after the
output; with `--json`, only when standard output does not hold the answer, which carries
both.

Exit 0 when the command did what was asked, 1 for a negative answer (nothing to print, no
passage, a declined prompt, a section not confirmed), 2 when it could not run: a usage
error, no terminal for what a person must do, a refusal of the server, a server out of
reach, an unknown target, or a field or an operation the server does not support.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import hashlib
import json
import posixpath
import re
import sys
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, Literal, TextIO

from loom import _checkout
from loom.cli_declaration import agent_options
from loom.errors import LoomError, NotAppliedError

if TYPE_CHECKING:
    from loom.agent import Agent

EXIT_OK, EXIT_NEGATIVE, EXIT_FAILED = 0, 1, 2
# Every string a `loom docs` command prints of its own, by key; `loom call` prints
# `cli.no_terminal` and `cli.declined` too.
CLI_TEXT: Mapping[str, str] = {
    "cli.refused": "loom docs {cmd}: {message} ({reason})",
    # One line a field of a refused request, under the refusal.
    "cli.refused_field": "  {where}: {message}",
    # What a command refuses before it sends a request.
    "cli.usage": "loom docs {cmd}: {message}",
    "cli.not_supported": "this server does not support {field}; nothing was {what}",
    "cli.no_terminal": "{cmd}: a person must run this in their own terminal; agents: tell the user",
    "cli.declined": "nothing was changed",
    "cli.no_such_document": "loom docs {cmd}: {address}: no such document",
    "cli.repo_unknown": "loom docs {cmd}: {ref}: unknown to this server, or you cannot read it",
    "cli.repo_ambiguous": (
        "loom docs {cmd}: {ref} names more than one repository ({names}); name one by its "
        "code namespace"
    ),
    "cli.repo_no_address": (
        "loom docs {cmd}: {repo}: its remote names no host, owner and name, so its files have "
        "no document address"
    ),
    "cli.repo_needed": (
        "loom docs {cmd}: name the repository with --repo; this directory is not a checkout of one"
    ),
    "cli.enable_already_on": "{repo}: repository documents are already on ({paths})",
    "cli.enable_not_admin": (
        "loom docs enable: only an admin of {repo} can turn on repository documents; ask one "
        "to run {cmd}"
    ),
    "cli.enable_paths": "Paths: {paths}",
    "cli.enable_prompt": "Turn on repository documents for {repo}? [y/N] ",
    "cli.enable_done": (
        "repository documents are on for {repo}; the next ingest pass brings the files over"
    ),
    "cli.location_repository": "{repo_path} › {section}",
    "cli.location": "[{uri}] {section}",
    "cli.location_document": "(whole document)",
    "cli.scope_usage": "loom docs {cmd}: name --repo or --namespace, not both",
    "cli.stale_ahead": ", your {trunk} is {n} commits ahead",
    "cli.stale_refresh_hint": " (--refresh checks now)",
    "cli.stale_refresh_refused": (
        "loom docs stale: could not refresh {repo} ({message}); listing what Loom last checked"
    ),
    # Printed class by class, a class of no mark left out.
    "cli.stale_counts": (
        "{a} possibly stale sections · {b} code changed (body) · {m} code moved · {r} back "
        "to anchored text"
    ),
    "cli.label.code_changed_body": "[code changed (body)]",
    "cli.label.code_moved": "[code moved]",
    "cli.label.back": "[code back to anchored text]",
    "cli.label.back_source": "[source back to the revision it was built from]",
    "cli.stale_by": "by {author}",
    "cli.stale_confirm": '{cmd} --note "<why it still holds>"',
    "cli.stale_confirm_source": '{cmd} --note "<why it still holds>"',
    "cli.stale_confirm_decision": "confirm: {cmd} --note '…'",
    # A decision mark lists under the namespace of the document resting on the decision.
    "cli.stale_decision_hint": (
        "No decision marks on {repo}'s documents; for documents in another namespace: loom "
        "docs stale --namespace <namespace> --cause decision."
    ),
    "cli.stale_needs_writer": (
        "confirming this needs writer on {namespace}; ask a writer of it, or an admin of it "
        "to grant you writer"
    ),
    "cli.stale_by_commit": "{c} ({author}): {n} sections",
    "cli.stale_by_source": "built from: {n} documents",
    # What this checkout's copy of a marked section of its own repository means.
    "cli.stale_fixed": "fixed in your checkout",
    "cli.stale_fixed_confirm": "clears when your change reaches trunk; don't confirm",
    "cli.stale_predates": "your checkout predates {c}",
    "cli.covering_usage": "loom docs covering: name a path, --symbol or --changed",
    "cli.covering_header.one": "{path} in {repo}: 1 covering section",
    "cli.covering_header.many": "{path} in {repo}: {n} covering sections",
    "cli.covering_anchor.symbol": "describes {name}",
    "cli.covering_anchor.file": "covers {path}",
    "cli.covering_anchor.glob": "covers {declared}",
    # Covering rows may be unmarked, so the class a stale listing leaves bare has a label.
    "cli.label.possibly_stale": "[possibly stale]",
    "cli.covering_not_in_hook": "not in your hook: {reason}",
    "cli.covering_reason.not_taken_up": "not taken up",
    "cli.covering_reason.host_loaded": "loaded by the agent already",
    "cli.covering_reason.glob_without_prefix": "glob without a folder",
    "cli.covering_more": "{n} more: {cmd}",
    # Past --limit's bound no command lists more.
    "cli.covering_nearest": "the nearest {n} of {total} covering sections are listed",
    "cli.covering_changed_cut": "{n} more changed files were left out; name them one at a time",
    "cli.covering_changed_failed": (
        "loom docs covering: git could not list this checkout's changes against {base}"
    ),
    "cli.covering_changed_no_checkout": (
        "loom docs covering: --changed reads a git checkout; this directory is not one"
    ),
    "cli.covering_changed_none": "the branch changes no file against {base}",
    "cli.covering_none.one": "1 changed file has no covering section",
    "cli.covering_none.many": "{m} changed files have no covering section",
    "cli.row_missing": (
        "loom docs confirm: no row {n} in a listing from this server and org; run loom docs "
        "stale first"
    ),
    "cli.row_changed": (
        "row {n}: the mark changed since the listing; run loom docs stale and read the change first"
    ),
    "cli.row_changed_note": "  now: {note}",
    "cli.confirm_usage": (
        "loom docs confirm: name one of: a document with --section <heading> or --document, "
        "--row <n>, or --commit <commit> with --moved, --body or --returned"
    ),
    "cli.confirm_seen_usage": (
        "loom docs confirm: name what you read: --seen <commit> for a code mark, "
        "--document with --seen-revision <source>@<n> (and --mark <mark_id> for a source no "
        "longer available) for a built-from mark, or --document with --seen-decision "
        "<namespace>/decision:<hex>@<n> for a decision mark"
    ),
    "cli.confirm_bad_seen_revision": (
        "loom docs confirm: --seen-revision takes <source>@<revision>, or "
        "<source>@<revision>:deleted for a deleted source's last revision"
    ),
    "cli.confirm_bad_seen_decision": (
        "loom docs confirm: --seen-decision takes <namespace>/decision:<16 hex>@<version>"
    ),
    "cli.confirm_done": "confirmed {location}",
    "cli.confirm_not_open": (
        "{location}: not confirmed; it has no open mark now (cleared, or its text changed "
        "since the listing); run loom docs stale"
    ),
    "cli.confirm_revision_moved": (
        "{location}: not confirmed; the document changed since it was read; run loom docs stale"
    ),
    "cli.confirm_prompt": "{location} is {why}; confirm it as you? [y/N] ",
    "cli.confirm_why.protected": "protected",
    "cli.confirm_why.agent_drafts": "under Agent drafts",
    "cli.confirm_commit_list": (
        "{n} sections where {c} {what}; each is confirmed with its own seen commit:"
    ),
    "cli.confirm_commit_what.moved": "moved the code",
    "cli.confirm_commit_what.body": "changed only bodies",
    "cli.confirm_commit_what.returned": "changed code that is now back as the text describes it",
    "cli.stale_draft": "draft waiting ({author}, {age}): {cmd}",
    "cli.diff_needs_uri": "loom docs {cmd}: name the document with --uri",
    # The review of agents' document drafts and the rules that hold them.
    "cli.review.draft_row": (
        '[{n}] {uri}  {id} by {author}, {age}, base revision {base}, {size}: "{note}"'
    ),
    "cli.review.draft_row_new": (
        "[{n}] {uri}  {id} by {author}, {age}, a new document replacing {replaces}, {size}: "
        '"{note}"'
    ),
    "cli.review.draft_row_code": (
        '[{n}] {uri}  {id} Loom, from code at {author}\'s request, {age}, {base}, {size}: "{note}"'
    ),
    "cli.review.row_base_new": "a new document",
    "cli.review.row_base": "base revision {base}",
    "cli.review.none": "no document draft waits for review",
    "cli.review.decided_header": "Outdated or decided in the last 30 days:",
    "cli.review.decided_row": "{id} {uri}: {state}{by}{note}",
    "cli.review.usage": "loom docs {cmd}: name a draft id or --row <n>",
    "cli.review.row_missing": (
        "loom docs {cmd}: no row {n} in a drafts listing from this server and org; run loom "
        "docs drafts first"
    ),
    "cli.review.no_draft": (
        "loom docs {cmd}: {id}: no such draft of {address}, or you cannot read it"
    ),
    "cli.review.id_ambiguous": (
        "loom docs {cmd}: {id} starts more than one draft id of {address}; give the whole id"
    ),
    "cli.review.not_open": (
        "loom docs {cmd}: draft {id} is {state}; only an open draft is published"
    ),
    "cli.review.change_note": "Change note: {note}",
    "cli.review.authors": "{draft} against {published}",
    "cli.review.authors_code": (
        "Drafted from code by Loom at {author}'s request against {published}"
    ),
    "cli.review.base": "Builds on revision {base}; written {age} ago",
    "cli.review.base_new": "A new document; written {age} ago",
    "cli.review.state": "This draft is {state}: {note}",
    "cli.review.creates": "Publishing creates {uri}",
    "cli.review.replaces": "Publishing marks replaced:",
    "cli.review.replaced": "  {name}",
    "cli.review.replaced_refused": "  {name}: you cannot replace it, so publishing is refused",
    "cli.review.sources": "Publishing records it built from:",
    "cli.review.source.live": "  {name} at revision {revision}",
    "cli.review.source.revised": "  {name} at revision {revision}, since revised to {now}",
    "cli.review.source.deleted": "  {name} at revision {revision}, since deleted",
    "cli.review.source_refused": "  a source you cannot read or record: publishing is refused",
    "cli.review.unreplaces": "Publishing no longer marks replaced:",
    "cli.review.unrecords": "Publishing no longer records it built from:",
    "cli.review.unread": "  a document you cannot read",
    "cli.review.clears": "Publishing clears:",
    "cli.review.after_draft": "Opened after this draft; publishing does not address it:",
    "cli.review.mark": "  {section}",
    "cli.review.outdates": "Publishing outdates the open drafts {drafts}",
    "cli.review.synced": "{source} syncs this document: its next sync replaces what you publish",
    "cli.review.stat": "{plus} added, {minus} removed",
    "cli.review.publish_prompt": "Publish draft {id} of {uri} as revision {revision}? [y/N] ",
    "cli.review.reject_prompt": "Reject draft {id} of {uri}? [y/N] ",
    "cli.review.publish_prompt_new": "Publish draft {id}, creating {uri}? [y/N] ",
    "cli.review.publish_prompt_links": (
        "Publish the links of draft {id} of {uri}, keeping revision {revision}? [y/N] "
    ),
    "cli.review.published": "published draft {id} of {uri} as revision {revision}",
    "cli.review.published_links": (
        "published the links of draft {id} of {uri}; revision {revision} stays live"
    ),
    "cli.review.rejected": "rejected draft {id} of {uri}",
    "cli.review.protect_usage": "loom docs {cmd}: name a document or --prefix <prefix>, not both",
    "cli.review.namespace_unknown": "loom docs {cmd}: {namespace}: no such namespace or collection",
    "cli.review.prefix_what": "every document of {namespace} under '{prefix}', now and later",
    "cli.review.protect_prompt": "Protect {what}? [y/N] ",
    "cli.review.unprotect_prompt": "Remove the protection of {what}? [y/N] ",
    "cli.review.protected": "protected {what}",
    "cli.review.unprotected": "removed the protection of {what}",
    "cli.review.prefix_unchanged": "{what}: already protected",
    "cli.review.prefix_absent": "{what}: no such protected prefix",
    "cli.review.children_without": "collections inside {namespace} without this rule: {names}",
    "cli.review.policy": "{namespace}: document review is {policy}{by}",
    "cli.review.policy_unchanged": "{namespace}: document review is already {policy}",
    "cli.review.policy_change": "setting document review of {namespace} to {policy}: {what}",
    "cli.review.policy_what.agent_drafts": (
        "an agent's text edit of a published document waits as a draft a person publishes or "
        "rejects, and its other changes to one are refused"
    ),
    "cli.review.policy_what.off": (
        "agents' edits of published documents are published; drafts already waiting stay decidable"
    ),
    "cli.review.policy_apply": "nothing was changed; to set it, run {cmd}",
    "cli.review.policy_prompt": "Set document review of {namespace} to {policy}? [y/N] ",
    "cli.review.policy_done": "{namespace}: document review is now {policy}",
    "cli.files.ls_stopped": "loom docs ls: stopped after {n} entries; list a deeper prefix",
    "cli.files.replaced": "loom docs cat: {address}: replaced by {replacer}: read that one instead",
    "cli.files.replaced_unreadable": (
        "loom docs cat: {address}: replaced by a document you cannot read"
    ),
    "cli.files.turns_alone": "loom docs cat: --turns takes no --lines or -n",
    "cli.files.no_turns": "loom docs cat: {address}: no turns (time_precision: {precision})",
    "cli.files.not_discussion": "loom docs cat: {address}: not a meeting or chat document",
    "cli.files.grep_stopped": (
        "loom docs grep: stopped after {n} lines; narrow the pattern or the prefix, or raise "
        "--limit"
    ),
    "cli.search.live_sources": (
        "live_sources is not read here: loom call knowledge.search prints the live section"
    ),
    "cli.search.where_revision": "revision {n}",
    "cli.search.speakers_more": "{names} and {n} more",
    "cli.search.where_from": "from {name}",
    "cli.search.where_recorded": "recorded {at}",
    "cli.search.where_key": "key {path}",
    "cli.search.where_page": "page {n}",
    "cli.search.where_pages": "pages {a}-{b}",
    "cli.search.where_slide": "slide {n}",
    "cli.search.where_slides": "slides {a}-{b}",
    "cli.search.where_row": "row {n}",
    "cli.search.where_rows": "rows {a}-{b}",
    "cli.search.where_line": "line {n}",
    "cli.search.where_lines": "lines {a}-{b}",
    "cli.search.and": " and ",
    "cli.search.scores": "score {score}  similarity {similarity}",
    "cli.search.score_lexical": "lexical {score}",
    "cli.search.score_keys": "keys {keys}",
    "cli.search.score_folded": "folded {n}",
    "cli.search.score_noise": "noise",
    "cli.search.not_scored": "not scored: ordered by date",
    "cli.search.ranked": "ranked by: {parts}",
    "cli.search.ranked_recent": "ranked by: date, newest first",
    "cli.search.vector": "vector search {methods}",
    "cli.search.vector_scanned": "vector search {methods} ({reasons})",
    "cli.search.method.hnsw": "hnsw index",
    "cli.search.method.brute_force": "brute force",
    # Why a search ranked an indexed namespace by the exact scan, by the server's word.
    "cli.search.skip.building": "index building",
    "cli.search.skip.merging": "index merging",
    "cli.search.skip.filtered": "filtered search",
    "cli.search.skip.page_size": "large page",
    "cli.search.skip.requested": "brute force requested",
    "cli.search.skip.unverified": "index not verified",
    "cli.search.skip.failed": "index failed",
    "cli.search.lexical": "lexical search {methods}",
    "cli.search.reranked": "reranked by {name}",
    "cli.search.tie": (
        "more passages matched the words equally than the page holds, so the closest in "
        "meaning are shown"
    ),
    "cli.search.not_searched": "not searched: {names}; name one with --namespace to search it",
    "cli.search.not_searched_more": " and {n} more",
    "cli.search.more": "more: --cursor {cursor}",
    "cli.hidden.counts": "{namespace}: {n} not checked ({m} with a stored original, {k} without)",
    "cli.hidden.effect": (
        "With --apply each document with a stored original is re-extracted from it. One "
        "whose extracted text differs from its live revision is reported as text_changed and "
        "left as it is: nothing is published, no mark is raised, no draft is outdated. "
        "Documents without a stored original stay not checked."
    ),
    "cli.hidden.skipped": "{namespace}: skipped ({message})",
    "cli.hidden.unread": (
        "{namespace}: the server could not count the documents not checked; run it again"
    ),
    "cli.hidden.replaced": (
        "the last run's progress file is replaced; --resume continues it instead"
    ),
    "cli.hidden.progress": (
        "{namespace}: {done} documents: {checked} checked, {text_changed} text_changed, "
        "{no_original} no_original, {gone} gone, {conflict} conflict, {failed} failed"
    ),
    "cli.hidden.left": (
        "{namespace}: still not checked: {n} ({k} without a stored original, {t} whose text "
        "changed: ingest them again to publish the new text)"
    ),
    "cli.check.usage": (
        "loom docs check: name a document, --repo, --namespace, --changed or --local"
    ),
    "cli.check.checkout_usage": (
        "loom docs check: --changed or --local checks this checkout: name one of them, with no "
        "document or --namespace beside it"
    ),
    "cli.check.checkout_codes": (
        "loom docs check: --changed and --local check only {checked}, not {codes}"
    ),
    "cli.check.code_missing": (
        "this server does not run the document check {code}; nothing was checked"
    ),
    "cli.check.header": "{target}: document checks",
    "cli.check.finding": "{code}  {severity}  documents: {count}{status}",
    "cli.check.finding_repositories": "{code}  {severity}  repositories: {count}{status}",
    "cli.check.counts": "counts",
    "cli.check.not_counted": "not counted (--codes)",
    "cli.check.place": "  {where}  {detail}",
    "cli.check.place_group": "  group {group}  {where}  {detail}",
    "cli.check.place_boilerplate": "  shared boilerplate  {where}  {detail}",
    "cli.check.low": "  {repo}: {value} {share}",
    "cli.check.remedy": "  remedy: {remedy}",
    "cli.check.note": "  note: {note}",
    "cli.check.not_checked": "{code}: not checked: {reason}",
    "cli.check.precision": "  precision over {days} days: {buckets}",
    "cli.check.confirms": (
        "  confirms: {n}, by agents or unattended {share} · open longer than {days} days: {old}"
    ),
    "cli.check.anchor": "  {where}  `{declared}` ({channel} {kind}): {state}",
    "cli.check.anchor_totals": "anchors of {n} documents by state and channel: {totals}",
    "cli.check.state.missing": "missing — nothing at the indexed head",
    "cli.check.state.unresolved": "unresolved — no definition by that name",
    "cli.check.state.ambiguous": "unresolved — several definitions by that name",
    "cli.check.state.repository_unknown": (
        "not compared — the repository is unknown to this server, or you cannot read it"
    ),
    "cli.check.state.not_indexed": "not compared — the repository is not indexed yet",
    "cli.check.state.no_repository_scope": "not compared — the document names no repository",
    "cli.check.summary": "findings that count: {codes}",
    "cli.check.summary_clean": "no finding counts",
    "cli.check.no_checkout": (
        "loom docs check: --changed and --local read a git checkout; run it inside one"
    ),
    "cli.check.no_base": (
        "loom docs check: this checkout does not hold {base} or its history; fetch the base "
        "branch (actions/checkout with fetch-depth: 0)"
    ),
    "cli.check.local_no_base": (
        "loom docs check: this checkout does not hold {base}; a symbol anchor resolves after "
        "merge only in an untracked file"
    ),
    "cli.check.git_failed": "loom docs check: git could not list this checkout's files",
    "cli.check.no_files": "no Markdown file to check",
    "cli.check.outside": "{path}: its real path is outside the checkout; not checked",
    "cli.check.dangling": "{path}: a symbolic link to nothing; not checked",
    "cli.check.too_large": "{path}: over 1 MiB, not checked",
    "cli.check.checkout_header": (
        "{repo}: {n} Markdown files of this checkout, against the code indexed at {commit}"
    ),
    "cli.check.not_indexed": "no commit yet",
    "cli.check.file": "{path}",
    "cli.check.file_not_selected": (
        "{path}  (the repository's document paths do not select it: it is not a document)"
    ),
    "cli.check.text_anchor": "  {code}  {where}  `{declared}` ({channel} {kind}): {state}{status}",
    "cli.check.text_resolves": (
        "  anchor_broken  {where}  `{declared}` ({channel} {kind}): {state}; resolves after merge"
    ),
    "cli.check.text_warning": "  {code}  {where}  {text}{status}",
    "cli.check.text_link": "  {code}  {where}  link to `{link}`: no Loom document there{status}",
    "cli.check.text_note": "{code}: {note}",
    # `loom docs deleted`: why each document was deleted (`deleted_reason`; `person` for
    # "" too), what a restore brings back, and the lines under it.
    "cli.deleted.person": "deleted{who}",
    "cli.deleted.moved": "moved to another namespace{who}",
    "cli.deleted.source_retired": "deleted{who}; {cause}: {source} was removed",
    "cli.deleted.store_retired": "deleted; {cause}: {source} no longer lists it",
    "cli.deleted.copy_expired": "deleted; {cause}: {source}'s connection expired or lost access",
    "cli.deleted.excluded": "excluded from {source}{who}",
    "cli.deleted.decisions": "  {n} decisions come back if restored by {until}",
    "cli.deleted.decisions_one": "  1 decision comes back if restored by {until}",
    "cli.deleted.decisions_gone": "  its decisions won't come back",
    "cli.deleted.note_store": "  note: {source}'s next sync may delete it again",
    "cli.deleted.note_copy": (
        "  note: {source}'s next sync imports a fresh copy once its access is verified, and "
        "may delete this one"
    ),
    "cli.deleted.restore": "  restore: {command}",
    "cli.deleted.let_in": "  let back in: {command}",
    "cli.deleted.more": "more: {command}",
}
# The address form that names a document's namespace: namespace names never hold '/'.
KNOWLEDGE_ADDRESS = "knowledge:"
# What `--repo` names, for every command that takes it.
REPO_HELP = "the repository: its code namespace, owner/name, host/owner/name, remote URL or id"
ENABLE_DESCRIPTION = """Turn a repository's own Markdown files into documents: what turning
it on does is printed first, and a person at a terminal answers before anything changes.
Only an admin of the repository can turn it on. The paths are --paths, else the stored
ones, else the server's default; the link template is kept.

Exit 0 when the documents are on (now or already), 1 when you answered no, 2 when it could
not run: no terminal, not an admin, an unknown repository, one whose remote names no host,
owner and name, or a server that does not support it."""

Runner = Callable[[argparse.Namespace, "Agent"], Awaitable[int]]
Done = Literal["listed", "printed", "searched", "changed", "checked", "confirmed"]


class Stop(Exception):
    """Ends a command with exit `code`; what it had to say is printed."""

    def __init__(self, code: int) -> None:
        super().__init__(code)
        self.code = code


def add_parser(sub: Any) -> None:
    from loom import (
        cli_docs_check,
        cli_docs_covering,
        cli_docs_deleted,
        cli_docs_files,
        cli_docs_hidden,
        cli_docs_marks,
        cli_docs_review,
        cli_docs_search,
    )

    p = sub.add_parser(
        "docs",
        help="read and search Loom's documents with the stored session "
        "(`loom knowledge`, in the server package, manages their sources and schema checks)",
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument(
        "--namespace", help="the namespace to act in (default: your token's first namespace)"
    )
    common.add_argument("--org", help="its org (default: the token's)")
    common.add_argument(
        "--server",
        help="server URL (default: LOOM_BASE_URL, else the one `loom login` signed in to)",
    )
    common.add_argument(
        "--profile", help="credentials profile (default: LOOM_PROFILE or 'default')"
    )
    common.add_argument("--json", action="store_true", help="print the operation's answer")
    actions = p.add_subparsers(dest="action", required=True)
    cli_docs_files.add_ls_parser(actions, common)
    cli_docs_files.add_cat_parser(actions, common)
    cli_docs_files.add_grep_parser(actions, common)
    cli_docs_search.add_search_parser(actions, common)
    cli_docs_marks.add_stale_parser(actions, common)
    cli_docs_marks.add_confirm_parser(actions, common)
    cli_docs_covering.add_covering_parser(actions, common)
    cli_docs_check.add_check_parser(actions, common)
    _add_enable_parser(actions, common)
    cli_docs_hidden.add_parser(actions, common)
    cli_docs_review.add_parsers(actions, common)
    cli_docs_deleted.add_parser(actions, common)


def add_command(
    actions: Any,
    common: argparse.ArgumentParser,
    name: str,
    help_text: str,
    *,
    description: str | None,
    **options: Any,
) -> Any:
    """The parser of one `loom docs` command, with the group's common options."""
    return actions.add_parser(
        name,
        parents=[common],
        help=help_text,
        description=description,
        formatter_class=argparse.RawDescriptionHelpFormatter,
        **options,
    )


def _add_enable_parser(actions: Any, common: argparse.ArgumentParser) -> None:
    p = add_command(
        actions,
        common,
        "enable",
        "turn a repository's Markdown files into documents (a person, at a terminal)",
        description=ENABLE_DESCRIPTION,
    )
    p.add_argument("--repo", required=True, help=REPO_HELP)
    p.add_argument(
        "--paths",
        nargs="+",
        metavar="GLOB",
        help="the files to take, as globs from the repository root (default: the stored "
        "ones, else the server's)",
    )


def add_filter_options(p: argparse.ArgumentParser, what: str) -> None:
    """The tag and date filters `search` and `ls` share; `what` is what a tag keeps. Each
    flag takes one value, so a word after it is never read as a second one."""
    tags = p.add_mutually_exclusive_group()
    tags.add_argument(
        "--tag",
        action="append",
        metavar="T",
        help=f"only {what} that carry this tag (repeatable: any of them)",
    )
    tags.add_argument(
        "--all-tags",
        action="append",
        metavar="T",
        help=f"only {what} that carry this tag (repeatable: every one of them)",
    )
    p.add_argument(
        "--since",
        metavar="DATE",
        help="only documents dated at or after DATE: a day (YYYY-MM-DD, in UTC) or ISO 8601 "
        "with an offset",
    )
    p.add_argument("--until", metavar="DATE", help="only documents dated at or before DATE")


def filter_fields(args: argparse.Namespace) -> dict[str, Any]:
    """The operation's fields for the flags of `add_filter_options` that were given."""
    fields: dict[str, Any] = {}
    if args.tag:
        fields["tags"] = list(args.tag)
    if args.all_tags:
        fields["tags"] = list(args.all_tags)
        fields["tags_every"] = True
    if args.since is not None:
        fields["since"] = day_bound(args.since)
    if args.until is not None:
        fields["until"] = day_bound(args.until, end=True)
    return fields


def day_bound(text: str, *, end: bool = False) -> str:
    """A day (`YYYY-MM-DD`) as its first second in UTC, or its last with `end`, which is
    the instant a date filter compares to; any other text as typed, for the server to
    judge."""
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", text):
        return text
    return f"{text}T23:59:59Z" if end else f"{text}T00:00:00Z"


def positive(text: str) -> int:
    """An argument that counts something: 1 or more."""
    value = int(text)
    if value < 1:
        raise argparse.ArgumentTypeError("expected a number of 1 or more")
    return value


def run(args: argparse.Namespace, base_url: str | None) -> int:
    """Run one `loom docs` command; its exit code."""
    from loom import (
        cli_docs_check,
        cli_docs_covering,
        cli_docs_deleted,
        cli_docs_files,
        cli_docs_hidden,
        cli_docs_marks,
        cli_docs_review,
        cli_docs_search,
    )

    commands: dict[str, tuple[Runner, Done]] = {
        "ls": (cli_docs_files.run_ls, "listed"),
        "cat": (cli_docs_files.run_cat, "printed"),
        "grep": (cli_docs_files.run_grep, "searched"),
        "search": (cli_docs_search.run_search, "printed"),
        "stale": (cli_docs_marks.run_stale, "listed"),
        "confirm": (cli_docs_marks.run_confirm, "changed"),
        "covering": (cli_docs_covering.run_covering, "listed"),
        "check": (cli_docs_check.run_check, "checked"),
        "enable": (run_enable, "changed"),
        "recheck-hidden": (cli_docs_hidden.run_recheck, "changed"),
        "drafts": (cli_docs_review.run_drafts, "listed"),
        "diff": (cli_docs_review.run_diff, "printed"),
        "publish": (cli_docs_review.run_publish, "changed"),
        "reject": (cli_docs_review.run_reject, "changed"),
        "protect": (cli_docs_review.run_protect, "changed"),
        "unprotect": (cli_docs_review.run_unprotect, "changed"),
        "review-policy": (cli_docs_review.run_review_policy, "changed"),
        "deleted": (cli_docs_deleted.run_deleted, "listed"),
    }
    runner, done = commands[args.action]

    async def go() -> int:
        try:
            async with docs_session(args, base_url) as agent:
                return await runner(args, agent)
        except Stop as e:
            return e.code
        except NotAppliedError as e:
            return refuse_not_applied(e.fields, what=done)
        except LoomError as e:
            return fail(args.action, e)

    return asyncio.run(go())


@contextlib.asynccontextmanager
async def docs_session(
    args: argparse.Namespace, base_url: str | None, *, consumer: str = ""
) -> AsyncIterator[Agent]:
    """An agent with the stored session on `--namespace` and `--org`, each from the token
    unless given (as `loom call` reads them), labelled `consumer` ('' leaves the label to
    the token), closed on the way out."""
    from loom.agent import Agent

    agent = Agent(
        args.org or "",
        args.namespace or "",
        "loom-cli",
        base_url=base_url,
        profile=args.profile,
        consumer=consumer,
        **agent_options(),
    )
    try:
        claims = agent.transport.token_claims()
        agent.org = args.org or (claims.org if claims else None) or "dev"
        agent.namespace = args.namespace or (
            claims.namespaces[0] if claims and claims.namespaces else "local"
        )
        yield agent
    finally:
        await agent.close()


def say(key: str, /, **fields: object) -> None:
    """`CLI_TEXT[key]` filled with `fields`, on standard output."""
    print(line(CLI_TEXT[key].format_map(fields)))


def warn(key: str, /, **fields: object) -> None:
    """`CLI_TEXT[key]` filled with `fields`, on standard error."""
    print(_escaped(CLI_TEXT[key].format_map(fields)), file=sys.stderr)


def text_out(args: argparse.Namespace) -> TextIO:
    """Where a line that is not the answer goes: standard error under --json, which
    prints only the answers on standard output."""
    return sys.stderr if args.json else sys.stdout


def say_text(args: argparse.Namespace, key: str, /, **fields: object) -> None:
    """`CLI_TEXT[key]` filled with `fields`, on `text_out(args)`."""
    print_text(args, CLI_TEXT[key].format_map(fields))


def print_text(args: argparse.Namespace, text: object) -> None:
    """`text` on `text_out(args)`, escaped by `line` as that stream needs."""
    out = text_out(args)
    print(line(text, out=out), file=out)


def fail(cmd: str, err: LoomError) -> int:
    """Print a refusal of the server, or why it could not be reached, with its reason (the
    error code when it names none), then each field a refused request names with what
    is wrong with it; exit 2."""
    message = err.detail.get("message") or str(err)
    reason = err.detail.get("reason") or err.code
    warn("cli.refused", cmd=cmd, message=message, reason=reason)
    for named in err.detail.get("errors") or []:
        if isinstance(named, Mapping):
            where = ".".join(str(part) for part in named.get("loc") or [])
            warn("cli.refused_field", where=where, message=named.get("msg") or "")
    return EXIT_FAILED


def refuse_not_applied(fields: Sequence[str], *, what: Done) -> int:
    """Print that the server does not support `fields` (or an operation), so nothing was
    done; exit 2."""
    warn("cli.not_supported", field=", ".join(fields), what=what)
    return EXIT_FAILED


def on_terminal() -> bool:
    """Whether a person can answer here: standard input and output are a terminal."""
    return sys.stdin.isatty() and sys.stdout.isatty()


def client_channel() -> Literal["cli", "cli_unattended"]:
    """How a write reached Loom, as the server records it: `cli` from a person's terminal,
    `cli_unattended` from a script or an agent's shell."""
    return "cli" if on_terminal() else "cli_unattended"


def confirm_on_terminal(prompt: str) -> bool:
    """Whether the person at the terminal answered yes to `prompt`; False without one."""
    if not on_terminal():
        return False
    try:
        return input(line(prompt)).strip().lower() in {"y", "yes"}
    except EOFError:
        return False


def need_terminal(cmd: str) -> int:
    """Refuse what only a person at a terminal may do; exit 2."""
    warn("cli.no_terminal", cmd=f"loom docs {cmd}")
    return EXIT_FAILED


async def repositories(agent: Agent, ref: str) -> list[dict[str, Any]]:
    """The trunk rows of `code.repos` the caller reads that `ref` names. The server matches
    an owner/name, host/owner/name or remote URL by its owner/name, which may name one
    repository on each of several hosts, so the host a reference states is matched here,
    as are a code namespace and an id."""
    named = "/" in ref
    answer = await agent.call("code.repos", {"repo": ref} if named else {})
    rows = [
        r
        for r in answer.get("repos") or []
        if r.get("readable") and r.get("namespace") == r.get("primary_namespace")
    ]
    if not named:
        wanted = ref.removeprefix("repo:")
        return [r for r in rows if wanted in (r["namespace"], _repo_id(r))]
    if hosted := _checkout.canonical_remote(ref):
        rid = hashlib.sha256(hosted.encode()).hexdigest()[:10]
        return [r for r in rows if rid == _repo_id(r) or hosted == r.get("repo_key")]
    return rows


def _repo_id(row: Mapping[str, Any]) -> str:
    return str((row.get("documents") or {}).get("repo_id") or "")


async def one_repository(agent: Agent, ref: str) -> dict[str, Any] | None:
    """The trunk row of the one repository `ref` names; None when it names none or
    several, or the server refuses the read (code intelligence off, no code namespace)."""
    try:
        rows = await repositories(agent, ref)
    except LoomError:
        return None
    return rows[0] if len(rows) == 1 else None


async def repository(agent: Agent, ref: str, *, cmd: str) -> dict[str, Any]:
    """The trunk row of the one repository `ref` names; an unknown or unreadable one, or a
    reference that names several, ends the command."""
    rows = await repositories(agent, ref)
    if len(rows) == 1:
        return rows[0]
    if rows:
        warn("cli.repo_ambiguous", cmd=cmd, ref=ref, names=", ".join(r["namespace"] for r in rows))
    else:
        warn("cli.repo_unknown", cmd=cmd, ref=ref)
    raise Stop(EXIT_FAILED)


async def resolve_document(
    agent: Agent, target: str, *, cmd: str, repo: str = "", namespace: str = ""
) -> tuple[str, str]:
    """(namespace, source_uri) of a document target, by one rule in this order:
    `knowledge:<namespace>/<source_uri>` is that address; with `repo`, the target is a
    path in that repository; with neither `repo` nor `namespace` (what the person typed),
    a file of the current checkout is a document of the checkout's repository when its
    origin names one this server indexes; anything else is a source_uri in the agent's
    namespace."""
    if addressed := knowledge_address(target):
        return addressed
    if repo:
        return repository_document(await repository(agent, repo, cmd=cmd), target, cmd=cmd)
    if not namespace and (found := await _checkout_document(agent, target)):
        return found
    return agent.namespace, target


def knowledge_address(target: str) -> tuple[str, str] | None:
    """(namespace, source_uri) of `knowledge:<namespace>/<source_uri>`, None for any other
    text: a namespace name holds no `/`, so the first one ends it."""
    named, slash, source_uri = target.removeprefix(KNOWLEDGE_ADDRESS).partition("/")
    if target.startswith(KNOWLEDGE_ADDRESS) and named and slash and source_uri:
        return named, source_uri
    return None


async def _checkout_document(agent: Agent, target: str) -> tuple[str, str] | None:
    """The repository document of `target` when it is a file of the current checkout and
    the checkout's origin names one repository this server indexes and gives its
    documents an address; None otherwise."""
    found = _checkout.file_in_checkout(target)
    if found is None:
        return None
    path, origin = found
    row = await one_repository(agent, origin)
    if row is None or not _repo_id(row):
        return None
    return row["namespace"], _repo_document_uri(_repo_id(row), path)


def repository_document(row: Mapping[str, Any], path: str, *, cmd: str) -> tuple[str, str]:
    """(namespace, source_uri) of the document of the file at `path` in the repository of
    the trunk row `row`: its trunk code namespace and `repo-doc:<id>:<path>`."""
    return row["namespace"], _repo_document_uri(_address_id(row, cmd=cmd), path)


def _address_id(row: Mapping[str, Any], *, cmd: str) -> str:
    """The id the addresses of the documents of the trunk row `row`'s repository carry. A
    server that serves no id, or a repository whose remote names no host, owner and name,
    ends the command."""
    docs = row.get("documents") or {}
    if "repo_id" not in docs:
        raise NotAppliedError("", ("repository-document addresses",))
    if not docs["repo_id"]:
        warn("cli.repo_no_address", cmd=cmd, repo=row["namespace"])
        raise Stop(EXIT_FAILED)
    return str(docs["repo_id"])


def _repo_document_uri(rid: str, path: str) -> str:
    return f"repo-doc:{rid}:{posixpath.normpath(path)}"


async def run_enable(args: argparse.Namespace, agent: Agent) -> int:
    """Turn on a repository's Markdown files as documents, after a person at a terminal
    read what that does and answered yes."""
    # Imported here: it imports this module.
    from loom.cli_output import print_notes, session_words, shell_command

    row = await repository(agent, args.repo, cmd="enable")
    repo, docs = row["namespace"], row.get("documents") or {}
    if "enable_effects" not in docs:
        return refuse_not_applied(["repository-document notices"], what="changed")
    stored = list(docs.get("paths") or [])
    if docs.get("enabled") and args.paths in (None, stored):
        say_text(args, "cli.enable_already_on", repo=repo, paths=", ".join(stored))
        return EXIT_OK
    _address_id(row, cmd="enable")  # ends it before the prompt: the server would refuse
    if not docs.get("can_enable"):
        ask = shell_command(["loom", "docs", "enable", "--repo", repo], session_words(args))
        warn("cli.enable_not_admin", repo=repo, cmd=ask)
        return EXIT_FAILED
    paths = args.paths or stored
    print_text(args, docs["enable_effects"])
    say_text(args, "cli.enable_paths", paths=", ".join(paths))
    if not on_terminal():
        return need_terminal("enable")
    if not confirm_on_terminal(CLI_TEXT["cli.enable_prompt"].format(repo=repo)):
        say_text(args, "cli.declined")
        return EXIT_NEGATIVE
    answer = await agent.call(
        "code.repo.set_documents",
        {
            "org": row["org"],  # the repository's: a listing may hold another org's
            "namespace": repo,
            "enabled": True,
            "paths": paths,
            "link_template": docs.get("link_template", ""),
        },
    )
    if args.json:
        print(json.dumps(answer, indent=2, default=str))
    else:
        say("cli.enable_done", repo=repo)
        print_notes(answer)
    return EXIT_OK


def address(namespace: str, source_uri: str, *, qualified: bool) -> str:
    """A document's address as the commands print it: its source_uri, or its knowledge
    address when the command reads more than one namespace, so `cat` reads it back."""
    return f"{KNOWLEDGE_ADDRESS}{namespace}/{source_uri}" if qualified else source_uri


def line(text: object, *, keep: str = "\t", out: TextIO | None = None) -> str:
    """`text` for `out` (standard output by default): as stored when it is piped, so tools
    read it exactly; on a terminal every character that is not printable, but those in
    `keep`, is shown escaped, so stored control sequences never reach the terminal."""
    return _escaped(text, keep) if (out or sys.stdout).isatty() else str(text)


def _escaped(text: object, keep: str = "") -> str:
    """`text` with every character that is not printable, but those in `keep`, in its
    `repr` form."""
    return "".join(c if c.isprintable() or c in keep else repr(c)[1:-1] for c in str(text))
