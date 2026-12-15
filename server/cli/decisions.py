"""`loom decisions extract`: mine a knowledge document into decision records
(server/memory/app/decision_extract.py); `loom decisions extract-pr`: read one merged
pull request's description into decision records, as read-back does
(server/memory/app/pr_decision_extract.py). In-process, with no token: operator only."""

from __future__ import annotations

import argparse
import json
import sys
from typing import TYPE_CHECKING, Any

from server.cli._apply import add_apply_flags
from server.cli._ch import dry_run_orgs, run_connected

if TYPE_CHECKING:
    from server.code.app.prose_candidates import CodeDiscovery
    from server.memory.app.decision_extract import Action, ExtractReport

# Below this a window holds a sentence or two, too little to state a decision and its reason.
# not a setting: the floor of the --window-chars flag, which each run sets
_MIN_WINDOW_CHARS = 500


def _at_least(text: str, low: int) -> int:
    try:
        value = int(text)
    except ValueError:
        raise argparse.ArgumentTypeError(f"must be an integer, at least {low}") from None
    if value < low:
        raise argparse.ArgumentTypeError(f"must be at least {low}")
    return value


def _per_section(text: str) -> int:
    return _at_least(text, 1)


def _window_chars(text: str) -> int:
    return _at_least(text, _MIN_WINDOW_CHARS)


# How each printed action reads, applied and in a dry run; row_changed is never printed (a
# race, listed apart). A test checks every other Action has its line.
_ACTIONS: dict[Action, tuple[str, str]] = {
    "written": ("recorded", "would record"),
    "revised": ("revised", "would revise"),
    "unchanged": ("unchanged", "unchanged"),
    "flagged": ("tagged source-changed", "would tag source-changed"),
    "already_flagged": ("already tagged source-changed", "already tagged source-changed"),
    "not_ours": ("not revised", "would not revise"),
    "outcome_known": ("not revised", "would not revise"),
    "already_recorded": ("skipped", "would skip"),
    "already_in_block": ("already in the PR's block", "already in the PR's block"),
    "deleted_by_person": (
        "not rewritten: deleted by a person",
        "would not rewrite: deleted by a person",
    ),
    "rejected": ("not revised, marked wrong", "would not revise, marked wrong"),
    "reviewer_corrected": ("unchanged, corrected in review", "unchanged, corrected in review"),
}


def register_decisions_cli(sub: Any) -> None:
    p = sub.add_parser("decisions", help="Decision records mined from documents.")
    dsub = p.add_subparsers(dest="subcommand", required=True)
    p_ext = dsub.add_parser(
        "extract",
        help="Mine one knowledge document into decision records: the model reads the document "
        "whole (or in windows of whole sections past LOOM_MEMORY_DECISION_EXTRACT_WINDOW_CHARS; a "
        "heading over only an image and its caption is not sent), again when its reply holds "
        "no decision, and writes each decision's outcome, reasons and rejected options in its "
        "own words, each claim citing quotes of the text. A claim none of whose quotes is in "
        "the text is left out, and a decision whose outcome quote is missing or only in a "
        "recap, summary or background section is dropped; a second call, the support check, "
        "keeps only the claims their quotes state and reads the extractor's stored rows "
        "against the text. Kept decisions are written through decision.record as agent "
        "loom-decisions. A re-run revises or retires the extractor's own rows the text no "
        "longer states and tags a pinned or attested row source-changed instead: pinning or "
        "attesting freezes a row against re-extraction. Dry run by default (still calls the "
        "model); --apply writes. Exits 1 when it could not run on the document (no "
        "document, no chunks, no usable model, model calls held for the org, which stops "
        "the run with nothing more written and nothing retired, an unknown --repo or a "
        "namespace it may not use, --into without --repo or source on another repository's "
        "namespace, a --repo with no remote to tag rows with, the dashboard's repositories "
        "unread, its own rows unreadable, left in another namespace or linked to another "
        "repository, or in a dry run without their lineage edge yet, no window read), 2 when "
        "a write, or a read it needed (a window or its "
        "support check included), was refused or failed (a row changed since the run read "
        "it is reported, not counted).",
    )
    p_ext.add_argument("--org", required=True, help="The org of the namespace holding the document")
    p_ext.add_argument("--namespace", required=True, help="The namespace holding the document")
    p_ext.add_argument("--source-uri", required=True, help="The document's source_uri")
    p_ext.add_argument(
        "--repo",
        default="",
        help="The repository (owner/name or a remote URL) whose trunk code index resolves "
        "the document's code names; --into says where the rows go",
    )
    p_ext.add_argument(
        "--into",
        choices=["repo", "source"],
        default=None,
        help="With --repo, where the rows go: the repository's trunk code namespace (repo; "
        "the default for a document in a code namespace), or the document's namespace, "
        "tagged with the repository (source; the default otherwise), served before an edit "
        "to a session whose own namespace is the document's. A repository reader "
        "who cannot read the document's namespace sees a repo row's decision but is refused "
        "its source link.",
    )
    p_ext.add_argument(
        "--max-per-section",
        type=_per_section,
        default=3,
        help="Decisions kept per section, at least 1 (default 3)",
    )
    p_ext.add_argument(
        "--window-chars",
        type=_window_chars,
        default=None,
        help=f"Characters of the document per model call, at least {_MIN_WINDOW_CHARS} "
        "(default LOOM_MEMORY_DECISION_EXTRACT_WINDOW_CHARS)",
    )
    add_apply_flags(p_ext, writes="write the decision records")
    p_ext.set_defaults(func=_cmd_extract)
    p_pr = dsub.add_parser(
        "extract-pr",
        help="Read one merged pull request's description into decision records, as "
        "read-back would: its title and description without the Loom decisions block, HTML "
        "comments, checkbox lines and CI blocks, at most 5 decisions, each with an exact "
        "quote of its outcome and reason, written undecided into the repository's trunk "
        "code namespace citing pr:<host>/<owner>/<name>#<n>. A description under "
        "LOOM_CODE_PR_DECISIONS_MIN_CHARS calls no model. Dry run by default (still calls "
        "the model); --apply writes. Runs whether read-back is on or off, for any merged "
        "PR. Exits 1 when it could not run (not a trunk code namespace, the PR not merged "
        "or not readable on the forge, no usable model), 2 when a write or a read it "
        "needed was refused or failed.",
    )
    p_pr.add_argument("--org", required=True, help="The repository's org")
    p_pr.add_argument("--namespace", required=True, help="The repository's trunk code namespace")
    p_pr.add_argument("--pr", type=int, required=True, help="The merged PR's number")
    add_apply_flags(p_pr, writes="write the decision records")
    p_pr.set_defaults(func=_cmd_extract_pr)


def _cmd_extract(args: argparse.Namespace) -> int:
    from server.memory.app.decision_extract import extract_document

    async def _run(_ch: Any) -> int:
        report = await extract_document(
            args.org,
            args.namespace,
            args.source_uri,
            dry_run=bool(args.dry_run),
            repo=args.repo,
            into=args.into,
            max_per_section=args.max_per_section,
            window_chars=args.window_chars,
        )
        print_report(report)
        return exit_code(report)

    return run_connected(_run, orgs=dry_run_orgs(args))


def _cmd_extract_pr(args: argparse.Namespace) -> int:
    from server.clients.github import GitHubError
    from server.code.app.index.repo_registry import refresh_db_repos
    from server.code.app.repo_scope import trunk_namespace_of
    from server.code.app.run_links import repo_id_of_entry
    from server.code.domain.event_coverage import display_repo
    from server.code.domain.index.repos import repo_for_namespace
    from server.code.domain.pr_lexemes import strip_for_read_back
    from server.code.workers import pr_history
    from server.memory.app.pr_decision_extract import PrText, extract_pr
    from server.memory.domain import decision_extract as dx
    from server.memory.domain import pr_block
    from server.memory.domain.lineage import pr_citation
    from server.settings import settings

    async def _run(_ch: Any) -> int:
        await refresh_db_repos(force=True)
        cfg = repo_for_namespace(args.org, args.namespace)
        if cfg is None or trunk_namespace_of(args.org, args.namespace) != args.namespace:
            print(
                f"error: {args.namespace} is not a repository's trunk code namespace",
                file=sys.stderr,
            )
            return 1
        try:
            pr = await pr_history.merged_pr(cfg, args.pr)
        except GitHubError as e:
            print(f"error: #{args.pr} of {cfg.repo} could not be read: {e}", file=sys.stderr)
            return 1
        if pr is None:
            print(f"error: #{args.pr} is not a merged PR of {cfg.repo}", file=sys.stderr)
            return 1
        repo = display_repo(cfg)
        stripped = strip_for_read_back(pr.title, pr.body)
        if dx.too_short(pr.title, stripped, settings.code_pr_decisions_min_chars):
            print(
                f"{pr_citation(repo, pr.number)}: too short ({len(stripped)} characters); "
                "read-back calls no model"
            )
            return 0
        found = pr_block.find_block(pr.body)
        report = await extract_pr(
            args.org,
            args.namespace,
            PrText(
                repo=repo,
                repo_id=repo_id_of_entry(cfg),
                number=pr.number,
                title=pr.title,
                body=stripped,
                files=tuple(pr.files),
                merged_at=pr.merged_at,
                author_association=pr.author_association,
                forge=cfg.pr_source,
                block_claims=(
                    pr_block.block_claims(found) if isinstance(found, pr_block.Found) else ()
                ),
            ),
            dry_run=bool(args.dry_run),
        )
        print_report(report)
        return exit_code(report)

    return run_connected(_run, orgs=dry_run_orgs(args))


def exit_code(report: ExtractReport) -> int:
    """1 when the run could not go ahead (no document, no chunks, no usable model, model
    calls held for the org, which stops the run where it is and retires nothing, an
    unknown --repo or a namespace it may not use, --into without --repo or source on another
    repository's namespace, a --repo with no remote to tag rows with, the dashboard's
    repositories unread, the extractor's rows unreadable, left in another namespace or linked
    to another repository, or in a dry run without their lineage edge yet, no window read),
    2 when a write, or a read it needed (a window or its support check the model could not
    answer readably included), was refused or failed (in a dry run too), else 0. A row
    deleted or rewritten since the run read it, or one whose lineage edge was not written
    or changed since the run read it, is reported, not counted."""
    if report.error:
        return 1
    return 2 if report.refused or any(d.refused for d in report.dropped) else 0


def print_report(report: ExtractReport) -> None:
    """The run as a human reads it before pinning: every record with its code-link
    signals, and its body in a dry run or when a human must act on it; then what was
    dropped and why."""
    if report.error:
        print(f"error: {report.error}", file=sys.stderr)
        if not report.dropped:
            return
    print(
        f"{report.source_uri}: {report.windows} window(s), {len(report.records)} decision(s)"
        + (" (dry run)" if report.dry_run else "")
    )
    for rec in report.records:
        verb = _ACTIONS[rec.action][1 if report.dry_run else 0]
        print(f"- {verb} {rec.memory_key}" + (f": {rec.note}" if rec.note else ""))
        for line in rec.signals or ["no code names"]:
            print(f"    signal: {line}")
        if rec.code_discovery is not None:
            _print_code_discovery(rec.code_discovery)
        if report.dry_run:
            for name in rec.unresolved:
                print(f"    unresolved: {name}")
            for quote in rec.quotes:
                print("    quote: " + json.dumps(quote, ensure_ascii=False))
        if report.dry_run or rec.action in (
            "flagged",
            "already_flagged",
            "not_ours",
            "outcome_known",
        ):
            print("    decision.record " + json.dumps(rec.body, ensure_ascii=False))
    for d in report.dropped:
        quote = f": {d.quote[:120]!r}" if d.quote else ""
        print(f"- dropped [{d.section or '(untitled)'}] {d.reason}{quote}")
    for r in report.retried:
        print(f"- read again [{r.section or '(untitled)'}] {r.reason}")
    for section in report.image_only:
        print(f"- image-only, rationale not extracted: {section or '(untitled)'}")
    retire = "would delete" if report.dry_run else "deleted"
    for key in report.retired:
        print(f"- {retire} {key}: the document no longer states it")
    for pair in report.replaced:
        print(f"- {retire} {pair}: no longer stated, recorded under the new key")
    tag = "would tag" if report.dry_run else "tagged"
    for key in report.linked:
        print(f"- {tag} {key} with the repository")
    for line in report.refused + report.races:
        print(f"- not changed {line}")
    for line in report.edges_unwritten:
        print(
            f"- lineage edge may not be written {line}; "
            "a later run or the lineage worker writes a missing one"
        )
    for key in report.edges_moved:
        print(
            f"- lineage edge left as stored {key}: it changed since the run read it; "
            "another run on the document updates it, unless an erasure marked it"
        )
    in_records = {r.memory_key for r in report.records}
    for key in report.flagged:
        if key not in in_records:
            print(
                f"- {tag} {key} source-changed: pinned, attested or with a recorded outcome, "
                "the document no longer states it"
            )


def _print_code_discovery(discovery: CodeDiscovery) -> None:
    print(
        f"    code discovery: {discovery.status}"
        + (f": {discovery.note}" if discovery.note else "")
    )
    if discovery.quote:
        print("    document quote: " + json.dumps(discovery.quote, ensure_ascii=False))
    if discovery.as_of:
        print(
            f"    code index: {discovery.namespace} "
            f"{discovery.as_of.get('branch', '')}@{discovery.as_of.get('commit', '')}"
        )
    for candidate in discovery.candidates:
        print(
            f"    candidate (unverified): {candidate.path}:{candidate.start_line}-"
            f"{candidate.end_line} {candidate.symbol}"
        )
        print("      indexed excerpt: " + json.dumps(candidate.excerpt, ensure_ascii=False))
