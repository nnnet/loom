"""The code.* registry: one `Operation` per op, in the order the wire lists them.

The only module here that imports handlers; the model modules stay free of them.
"""

from __future__ import annotations

from server.code.api.models_branch import CodeBranchDiffInput, CodeBranchDiffOutput
from server.code.api.models_context import (
    CodeContextPackInput,
    CodeContextPackOutput,
    CodeContextPacksInput,
    CodeContextPacksOutput,
    CodeMapInput,
    CodeMapOutput,
)
from server.code.api.models_conventions import (
    CodeConventionsInput,
    CodeConventionsOutput,
    CodeSettingFactsInput,
    CodeSettingFactsOutput,
)
from server.code.api.models_grep import (
    CodeFilesInput,
    CodeFilesOutput,
    CodeGrepInput,
    CodeGrepOutput,
)
from server.code.api.models_history import (
    CodeBackportGapInput,
    CodeBackportGapOutput,
    CodeBackportGapsInput,
    CodeBackportGapsOutput,
    CodeBisectCandidatesInput,
    CodeBisectCandidatesOutput,
    CodeBlameRangeInput,
    CodeBlameRangeOutput,
    CodeFirstBuildInput,
    CodeFirstBuildOutput,
    CodeHistoryInput,
    CodeHistoryOutput,
    CodeSymbolHistoryInput,
    CodeSymbolHistoryOutput,
    CodeWhyInput,
    CodeWhyOutput,
)
from server.code.api.models_hooks import CodeChangedPathsInput, CodeChangedPathsOutput
from server.code.api.models_ingest import (
    CodeCalibrateInput,
    CodeCalibrateOutput,
    CodeRefreshInput,
    CodeRefreshOutput,
    CodeReindexInput,
    CodeReindexOutput,
    CodeScipIngestInput,
    CodeScipIngestOutput,
    CodeScipStatusInput,
    CodeScipStatusOutput,
)
from server.code.api.models_navigation import (
    CodeEnclosingInput,
    CodeEnclosingOutput,
    CodeExamplesInput,
    CodeExamplesOutput,
    CodeOutlineInput,
    CodeOutlineOutput,
    CodeTraceInput,
    CodeTraceOutput,
)
from server.code.api.models_outcome import CodeOutcomeInput, CodeOutcomeOutput
from server.code.api.models_read import CodeReadInput, CodeReadOutput
from server.code.api.models_repos import (
    CodeRepoAddBranchInput,
    CodeRepoAddInput,
    CodeRepoAddOutput,
    CodeRepoRemoteBranchesInput,
    CodeRepoRemoteBranchesOutput,
    CodeRepoRemoveAllInput,
    CodeRepoRemoveAllOutput,
    CodeRepoRemoveInput,
    CodeRepoRemoveOutput,
    CodeRepoSetAccessInput,
    CodeRepoSetAccessOutput,
    CodeRepoSetDocumentsInput,
    CodeRepoSetDocumentsOutput,
    CodeRepoSetSourceInput,
    CodeRepoSetSourceOutput,
    CodeReposInput,
    CodeReposOutput,
)
from server.code.api.models_review import (
    CodePrCheckInput,
    CodePrCheckOutput,
    CodeReviewBriefInput,
    CodeReviewBriefOutput,
)
from server.code.api.models_search import (
    CodeAskInput,
    CodeAskOutput,
    CodeSearchInput,
    CodeSearchOutput,
)
from server.code.api.models_status import (
    CodeCoverageInput,
    CodeCoverageOutput,
    CodeIndexErrorsInput,
    CodeIndexErrorsOutput,
    CodeIndexStatusInput,
    CodeIndexStatusOutput,
    CodeRecentCommitsInput,
    CodeRecentCommitsOutput,
)
from server.code.api.models_symbol import (
    CodeCallersInput,
    CodeCallersOutput,
    CodeEditContextInput,
    CodeImpactInput,
    CodeImpactOutput,
    CodeSymbolInput,
    CodeSymbolOutput,
)
from server.code.api.models_testing import (
    CodeCoverageClaimInput,
    CodeCoverageClaimOutput,
    CodeTestGateInput,
    CodeTestGateOutput,
    CodeTestHomeInput,
    CodeTestHomeOutput,
    CodeTestsForInput,
    CodeTestsForOutput,
)
from server.code.api.models_verify import (
    CodePathGuardsInput,
    CodePathGuardsOutput,
    CodeVerifyCitationsInput,
    CodeVerifyCitationsOutput,
    CodeVerifyInput,
    CodeVerifyOutput,
)
from server.code.app import result_lessons
from server.code.app.admin import handle_code_calibrate, handle_code_reindex
from server.code.app.ask import handle_code_ask
from server.code.app.backport import handle_code_backport_gap
from server.code.app.backport_gaps import handle_code_backport_gaps
from server.code.app.bisect import handle_code_bisect_candidates
from server.code.app.blame import handle_code_blame_range
from server.code.app.branch_diff import handle_code_branch_diff
from server.code.app.changed_paths import handle_code_changed_paths
from server.code.app.citations import handle_code_verify_citations
from server.code.app.context import (
    handle_code_context_pack,
    handle_code_context_packs,
    handle_code_map,
)
from server.code.app.conventions import handle_code_conventions
from server.code.app.coverage import (
    handle_code_coverage_claim,
    handle_code_test_home,
    handle_code_tests_for,
)
from server.code.app.files import handle_code_files
from server.code.app.first_build import handle_code_first_build
from server.code.app.grep import handle_code_grep
from server.code.app.index_status import (
    handle_code_coverage,
    handle_code_index_errors,
    handle_code_index_status,
    handle_code_recent_commits,
)
from server.code.app.ingest import (
    handle_code_refresh,
    handle_code_scip_ingest,
    handle_code_scip_status,
)
from server.code.app.outcome import handle_code_outcome
from server.code.app.path_guards import handle_code_path_guards
from server.code.app.pr_check import handle_code_pr_check
from server.code.app.read import handle_code_read
from server.code.app.repo_admin import (
    handle_code_repo_add,
    handle_code_repo_add_branch,
    handle_code_repo_remote_branches,
    handle_code_repo_remove,
    handle_code_repo_remove_all,
    handle_code_repo_set_access,
    handle_code_repo_set_documents,
    handle_code_repo_set_source,
    repo_add_audit_subject,
    repo_remove_all_audit_subject,
)
from server.code.app.repos import handle_code_repos
from server.code.app.review_brief import handle_code_review_brief
from server.code.app.search.handler import handle_code_search
from server.code.app.settings import handle_code_setting_facts
from server.code.app.symbol import (
    handle_code_callees,
    handle_code_callers,
    handle_code_edit_context,
    handle_code_enclosing,
    handle_code_examples,
    handle_code_history,
    handle_code_impact,
    handle_code_outline,
    handle_code_symbol,
    handle_code_test_gate,
    handle_code_trace,
    handle_code_verify,
)
from server.code.app.symbol_history import handle_code_symbol_history
from server.code.app.why import handle_code_why
from server.operations.base import Operation, Role

OPERATIONS: list[Operation] = [
    Operation(
        name="code.search",
        session_content=True,
        input_model=CodeSearchInput,
        output_model=CodeSearchOutput,
        handler=result_lessons.WithLessons(handle_code_search, result_lessons.search_paths),
        idempotent=True,
        required_role=Role.VIEWER,
    ),
    Operation(
        name="code.ask",
        input_model=CodeAskInput,
        output_model=CodeAskOutput,
        handler=handle_code_ask,
        idempotent=True,
        required_role=Role.VIEWER,
    ),
    Operation(
        name="code.symbol",
        session_content=True,
        input_model=CodeSymbolInput,
        output_model=CodeSymbolOutput,
        handler=handle_code_symbol,
        idempotent=True,
        required_role=Role.VIEWER,
    ),
    Operation(
        name="code.edit_context",
        maturity="experimental",
        session_content=True,
        input_model=CodeEditContextInput,
        output_model=CodeSymbolOutput,
        handler=handle_code_edit_context,
        idempotent=True,
        required_role=Role.VIEWER,
    ),
    Operation(
        name="code.callers",
        input_model=CodeCallersInput,
        output_model=CodeCallersOutput,
        handler=result_lessons.WithLessons(handle_code_callers, result_lessons.edge_paths),
        idempotent=True,
        required_role=Role.VIEWER,
    ),
    Operation(
        name="code.callees",
        maturity="experimental",
        input_model=CodeCallersInput,
        output_model=CodeCallersOutput,
        handler=result_lessons.WithLessons(handle_code_callees, result_lessons.edge_paths),
        idempotent=True,
        required_role=Role.VIEWER,
    ),
    Operation(
        name="code.impact",
        session_content=True,
        input_model=CodeImpactInput,
        output_model=CodeImpactOutput,
        handler=result_lessons.WithLessons(handle_code_impact, result_lessons.impact_paths),
        idempotent=True,
        required_role=Role.VIEWER,
    ),
    Operation(
        name="code.test_gate",
        session_content=True,
        maturity="experimental",
        input_model=CodeTestGateInput,
        output_model=CodeTestGateOutput,
        handler=handle_code_test_gate,
        idempotent=True,
        required_role=Role.VIEWER,
    ),
    Operation(
        name="code.test_home",
        maturity="experimental",
        input_model=CodeTestHomeInput,
        output_model=CodeTestHomeOutput,
        handler=handle_code_test_home,
        idempotent=True,
        required_role=Role.VIEWER,
    ),
    Operation(
        name="code.bisect_candidates",
        maturity="experimental",
        input_model=CodeBisectCandidatesInput,
        output_model=CodeBisectCandidatesOutput,
        handler=handle_code_bisect_candidates,
        idempotent=True,
        required_role=Role.VIEWER,
    ),
    Operation(
        name="code.backport_gap",
        maturity="experimental",
        input_model=CodeBackportGapInput,
        output_model=CodeBackportGapOutput,
        handler=handle_code_backport_gap,
        idempotent=True,
        required_role=Role.VIEWER,
    ),
    Operation(
        name="code.backport_gaps",
        maturity="experimental",
        input_model=CodeBackportGapsInput,
        output_model=CodeBackportGapsOutput,
        handler=handle_code_backport_gaps,
        idempotent=True,
        required_role=Role.VIEWER,
    ),
    Operation(
        name="code.blame_range",
        maturity="experimental",
        input_model=CodeBlameRangeInput,
        output_model=CodeBlameRangeOutput,
        handler=handle_code_blame_range,
        idempotent=True,
        required_role=Role.VIEWER,
    ),
    # The handler authorizes the repository's code namespace and each linked run's
    # namespace: a call naming only `repo` has no namespace for the gate to check, and a
    # refusal answers as an unknown repository.
    Operation(
        name="code.why",
        maturity="experimental",
        input_model=CodeWhyInput,
        output_model=CodeWhyOutput,
        handler=handle_code_why,
        idempotent=True,
        required_role=Role.VIEWER,
        skip_namespace_authz=True,
        row_scoped=True,
    ),
    Operation(
        name="code.branch.diff",
        maturity="experimental",
        input_model=CodeBranchDiffInput,
        output_model=CodeBranchDiffOutput,
        handler=handle_code_branch_diff,
        idempotent=True,
        required_role=Role.VIEWER,
    ),
    Operation(
        name="code.setting_facts",
        maturity="experimental",
        input_model=CodeSettingFactsInput,
        output_model=CodeSettingFactsOutput,
        handler=handle_code_setting_facts,
        idempotent=True,
        required_role=Role.VIEWER,
    ),
    Operation(
        name="code.conventions",
        maturity="experimental",
        input_model=CodeConventionsInput,
        output_model=CodeConventionsOutput,
        handler=handle_code_conventions,
        idempotent=True,
        required_role=Role.VIEWER,
    ),
    Operation(
        name="code.symbol_history",
        maturity="experimental",
        input_model=CodeSymbolHistoryInput,
        output_model=CodeSymbolHistoryOutput,
        handler=handle_code_symbol_history,
        idempotent=True,
        required_role=Role.VIEWER,
    ),
    Operation(
        name="code.first_build",
        maturity="experimental",
        input_model=CodeFirstBuildInput,
        output_model=CodeFirstBuildOutput,
        handler=handle_code_first_build,
        idempotent=True,
        required_role=Role.VIEWER,
    ),
    Operation(
        name="code.coverage_claim",
        maturity="experimental",
        input_model=CodeCoverageClaimInput,
        output_model=CodeCoverageClaimOutput,
        handler=handle_code_coverage_claim,
        idempotent=True,
        required_role=Role.VIEWER,
    ),
    Operation(
        name="code.review_brief",
        maturity="experimental",
        input_model=CodeReviewBriefInput,
        output_model=CodeReviewBriefOutput,
        handler=handle_code_review_brief,
        idempotent=True,
        required_role=Role.VIEWER,
    ),
    Operation(
        name="code.grep",
        input_model=CodeGrepInput,
        output_model=CodeGrepOutput,
        handler=result_lessons.WithLessons(handle_code_grep, result_lessons.grep_paths),
        idempotent=True,
        required_role=Role.VIEWER,
    ),
    Operation(
        name="code.read",
        maturity="experimental",
        session_content=True,
        input_model=CodeReadInput,
        output_model=CodeReadOutput,
        handler=result_lessons.WithLessons(handle_code_read, result_lessons.read_paths),
        idempotent=True,
        required_role=Role.VIEWER,
    ),
    Operation(
        name="code.tests_for",
        maturity="experimental",
        input_model=CodeTestsForInput,
        output_model=CodeTestsForOutput,
        handler=handle_code_tests_for,
        idempotent=True,
        required_role=Role.VIEWER,
    ),
    Operation(
        name="code.files",
        maturity="experimental",
        input_model=CodeFilesInput,
        output_model=CodeFilesOutput,
        handler=handle_code_files,
        idempotent=True,
        required_role=Role.VIEWER,
    ),
    Operation(
        name="code.enclosing",
        session_content=True,
        input_model=CodeEnclosingInput,
        output_model=CodeEnclosingOutput,
        handler=result_lessons.WithLessons(handle_code_enclosing, result_lessons.enclosing_paths),
        idempotent=True,
        required_role=Role.VIEWER,
    ),
    Operation(
        name="code.outline",
        maturity="experimental",
        session_content=True,
        input_model=CodeOutlineInput,
        output_model=CodeOutlineOutput,
        handler=result_lessons.WithLessons(handle_code_outline, result_lessons.outline_paths),
        idempotent=True,
        required_role=Role.VIEWER,
    ),
    Operation(
        name="code.verify",
        input_model=CodeVerifyInput,
        output_model=CodeVerifyOutput,
        handler=handle_code_verify,
        idempotent=True,
        required_role=Role.VIEWER,
    ),
    Operation(
        name="code.verify_citations",
        maturity="experimental",
        input_model=CodeVerifyCitationsInput,
        output_model=CodeVerifyCitationsOutput,
        handler=handle_code_verify_citations,
        idempotent=True,
        required_role=Role.VIEWER,
    ),
    Operation(
        name="code.path_guards",
        maturity="experimental",
        input_model=CodePathGuardsInput,
        output_model=CodePathGuardsOutput,
        handler=handle_code_path_guards,
        idempotent=True,
        required_role=Role.VIEWER,
    ),
    Operation(
        name="code.trace",
        input_model=CodeTraceInput,
        output_model=CodeTraceOutput,
        handler=handle_code_trace,
        idempotent=True,
        required_role=Role.VIEWER,
    ),
    Operation(
        name="code.context_pack",
        input_model=CodeContextPackInput,
        output_model=CodeContextPackOutput,
        handler=result_lessons.WithLessons(handle_code_context_pack, result_lessons.pack_paths),
        idempotent=True,
        required_role=Role.VIEWER,
    ),
    Operation(
        name="code.examples",
        maturity="experimental",
        input_model=CodeExamplesInput,
        output_model=CodeExamplesOutput,
        handler=handle_code_examples,
        idempotent=True,
        required_role=Role.VIEWER,
    ),
    Operation(
        name="code.history",
        input_model=CodeHistoryInput,
        output_model=CodeHistoryOutput,
        handler=handle_code_history,
        idempotent=True,
        required_role=Role.VIEWER,
    ),
    Operation(
        name="code.pr_check",
        maturity="experimental",
        input_model=CodePrCheckInput,
        output_model=CodePrCheckOutput,
        handler=handle_code_pr_check,
        idempotent=True,
        required_role=Role.VIEWER,
    ),
    Operation(
        name="code.map",
        maturity="experimental",
        input_model=CodeMapInput,
        output_model=CodeMapOutput,
        handler=handle_code_map,
        idempotent=True,
        required_role=Role.VIEWER,
    ),
    Operation(
        name="code.outcome",
        session_content=True,
        input_model=CodeOutcomeInput,
        output_model=CodeOutcomeOutput,
        handler=handle_code_outcome,
        idempotent=True,
        required_role=Role.VIEWER,
        writes=True,
    ),
    Operation(
        name="code.index_status",
        input_model=CodeIndexStatusInput,
        output_model=CodeIndexStatusOutput,
        handler=handle_code_index_status,
        idempotent=True,
        required_role=Role.VIEWER,
    ),
    # The code hook asks which files changed between its checkout's base commit and the
    # indexed one, from this host's mirror, before it answers for a file from the index.
    Operation(
        name="code.changed_paths",
        input_model=CodeChangedPathsInput,
        output_model=CodeChangedPathsOutput,
        handler=handle_code_changed_paths,
        idempotent=True,
        required_role=Role.VIEWER,
        maturity="experimental",
    ),
    # Org-level: the listing that says what a person may join cannot itself be
    # gated on the first code namespace — without org-readable widening that
    # would 403 every principal who has not joined the trunk. The handler
    # authorizes each entry and lists the rest request-only or not at all.
    Operation(
        name="code.repos",
        input_model=CodeReposInput,
        output_model=CodeReposOutput,
        handler=handle_code_repos,
        idempotent=True,
        required_role=Role.VIEWER,
        skip_namespace_authz=True,
        # A scoped token (ns_roles) has no single namespace to bind this
        # org-level listing to, so the transport gate admits it by its best
        # per-namespace role instead of answering IDENTITY_INCOMPLETE; the handler still
        # authorizes every entry per namespace and lists the rest request-only or not at all.
        deployment_scoped=True,
    ),
    # Org-level (no namespace to bind yet); the handler checks the caller belongs to the
    # org, the quota, and that GitHub answers. A write: it makes a namespace, its first
    # admin grant and an indexing job, so the token's own role is writer or above (a
    # signed-in member's is); grants are per namespace and there is none to read here.
    Operation(
        name="code.repo.add",
        input_model=CodeRepoAddInput,
        output_model=CodeRepoAddOutput,
        handler=handle_code_repo_add,
        idempotent=False,
        required_role=Role.WRITER,
        skip_namespace_authz=True,
        audit=True,
        audit_subject=repo_add_audit_subject,
    ),
    # A read of the remote before the add dialog offers branches.
    Operation(
        name="code.repo.remote_branches",
        input_model=CodeRepoRemoteBranchesInput,
        output_model=CodeRepoRemoteBranchesOutput,
        handler=handle_code_repo_remote_branches,
        idempotent=True,
        required_role=Role.VIEWER,
        skip_namespace_authz=True,
    ),
    Operation(
        name="code.repo.add_branch",
        input_model=CodeRepoAddBranchInput,
        output_model=CodeRepoAddOutput,
        handler=handle_code_repo_add_branch,
        idempotent=False,
        required_role=Role.ADMIN,
        audit=True,
    ),
    Operation(
        name="code.repo.remove",
        input_model=CodeRepoRemoveInput,
        output_model=CodeRepoRemoveOutput,
        handler=handle_code_repo_remove,
        idempotent=True,
        required_role=Role.ADMIN,
        audit=True,
    ),
    Operation(
        name="code.repo.remove_all",
        input_model=CodeRepoRemoveAllInput,
        output_model=CodeRepoRemoveAllOutput,
        handler=handle_code_repo_remove_all,
        maturity="experimental",
        idempotent=True,
        required_role=Role.ADMIN,
        audit=True,
        audit_subject=repo_remove_all_audit_subject,
        # One retirement per branch, then one erasure: past a 60 s client default.
        client_timeout_s=300,
    ),
    Operation(
        name="code.repo.set_access",
        input_model=CodeRepoSetAccessInput,
        output_model=CodeRepoSetAccessOutput,
        handler=handle_code_repo_set_access,
        # Two directory writes and two cache refreshes
        idempotent=True,
        required_role=Role.ADMIN,
        audit=True,
        maturity="experimental",
    ),
    Operation(
        name="code.repo.set_source",
        input_model=CodeRepoSetSourceInput,
        output_model=CodeRepoSetSourceOutput,
        handler=handle_code_repo_set_source,
        # One state write and one cache refresh
        idempotent=True,
        required_role=Role.ADMIN,
        audit=True,
        maturity="experimental",
    ),
    Operation(
        name="code.repo.set_documents",
        input_model=CodeRepoSetDocumentsInput,
        output_model=CodeRepoSetDocumentsOutput,
        handler=handle_code_repo_set_documents,
        # One state read and one state write
        idempotent=True,
        required_role=Role.ADMIN,
        audit=True,
        maturity="experimental",
    ),
    Operation(
        name="code.index_errors",
        input_model=CodeIndexErrorsInput,
        output_model=CodeIndexErrorsOutput,
        handler=handle_code_index_errors,
        idempotent=True,
        required_role=Role.VIEWER,
    ),
    Operation(
        name="code.recent_commits",
        input_model=CodeRecentCommitsInput,
        output_model=CodeRecentCommitsOutput,
        handler=handle_code_recent_commits,
        idempotent=True,
        required_role=Role.VIEWER,
    ),
    Operation(
        name="code.coverage",
        input_model=CodeCoverageInput,
        output_model=CodeCoverageOutput,
        handler=handle_code_coverage,
        idempotent=True,
        required_role=Role.VIEWER,
    ),
    Operation(
        name="code.context_packs",
        input_model=CodeContextPacksInput,
        output_model=CodeContextPacksOutput,
        handler=handle_code_context_packs,
        idempotent=True,
        required_role=Role.VIEWER,
    ),
    Operation(
        name="code.refresh",
        input_model=CodeRefreshInput,
        output_model=CodeRefreshOutput,
        handler=handle_code_refresh,
        idempotent=False,
        required_role=Role.WRITER,
        audit=True,
    ),
    Operation(
        name="code.scip_ingest",
        input_model=CodeScipIngestInput,
        output_model=CodeScipIngestOutput,
        handler=handle_code_scip_ingest,
        idempotent=True,  # re-upload of the same (batch_id, seq) converges
        required_role=Role.WRITER,
        audit=True,
    ),
    Operation(
        name="code.scip_status",
        input_model=CodeScipStatusInput,
        output_model=CodeScipStatusOutput,
        handler=handle_code_scip_status,
        idempotent=True,
        required_role=Role.VIEWER,
    ),
    Operation(
        name="code.reindex",
        maturity="experimental",
        input_model=CodeReindexInput,
        output_model=CodeReindexOutput,
        handler=handle_code_reindex,
        idempotent=False,
        required_role=Role.ADMIN,
        audit=True,
    ),
    Operation(
        name="code.calibrate",
        input_model=CodeCalibrateInput,
        output_model=CodeCalibrateOutput,
        handler=handle_code_calibrate,
        idempotent=False,
        required_role=Role.ADMIN,
        audit=True,
    ),
]
