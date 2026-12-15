"""The code plane's readers (server/code/store/index/): the search
legs under both scorings and every scope predicate, the edge reads in both
directions with and without the per-match cap, the PR/history readers with
and without the lexeme fallback, and the long tail of point readers."""

from __future__ import annotations

from datetime import UTC, date, datetime
from typing import Any

from tests.analyzer.cases._common import NS, ORG, SMALL_VEC
from tests.analyzer.corpus import Case, RecordingCH

MODULE = "server.code.store.index"
MODEL = "code-embed"


def _repo(ch: RecordingCH) -> Any:
    from server.code.store.index import CodeRepo

    return CodeRepo(ch)  # type: ignore[arg-type]


def _scope(kind: str) -> Any:
    from server.code.domain.search_scope import build_scope

    if kind == "globs":
        return build_scope(
            pattern="parseQuotaKey",
            path_globs=["src/**", "*.{h,cpp}"],
            exclude_globs=["**/tests/*"],
            langs=["cpp", "python"],
        )
    if kind == "regex":
        return build_scope(pattern="parse\\w+Key", regex=True, case_sensitive=True)
    return None


async def _search(ch: RecordingCH, c: dict[str, Any]) -> None:
    repo = _repo(ch)
    scope = _scope(c["scope"])
    prefix = "src/" if c["path_prefix"] else ""
    tokens = ["__"] if c["token_gate"] == "underscores" else ["quota", "key"]
    await repo.lexical_search_chunks(
        ORG,
        NS,
        MODEL,
        tokens,
        [1.0] * len(tokens),
        path_prefix=prefix,
        scope=scope,
    )
    await repo.vector_search_chunks(ORG, NS, MODEL, SMALL_VEC, path_prefix=prefix, scope=scope)
    await repo.vector_shortlist_ids(
        ORG, NS, MODEL, SMALL_VEC, n=500, path_prefix=prefix, scope=scope
    )
    await repo.exact_rerank_by_ids(
        ORG, NS, MODEL, SMALL_VEC, [("src/a.py", "c1"), ("src/b.py", "c2")]
    )
    # The card leg's read (and the off_domain gate's)
    await repo.vector_search_cards(ORG, NS, MODEL, SMALL_VEC, path_prefix=prefix, pool=15)
    # The source-only card read behind the concept leg's vocabulary
    await repo.vector_search_cards(
        ORG, NS, MODEL, SMALL_VEC, path_prefix=prefix, pool=5, skip_tests=True
    )
    # The definition leg's reads: the named symbols, then the chunks that define them
    await repo.symbols_named(
        ORG, NS, ["bulk_update", "combine"], qualified=["Query.combine"], per_name=32
    )
    await repo.definition_chunks(
        ORG, NS, MODEL, [("src/a.py", "pkg.a::Query::combine")], scope=scope
    )
    # and the functions a pasted traceback's frames name, by file and bare name
    await repo.function_chunks_in_files(
        ORG, NS, MODEL, ["src/a.py"], ["combine"], limit=400, scope=scope
    )
    # and the functions that hold a literal the text marks as code, through the n-gram index
    await repo.literal_function_chunks(
        ORG,
        NS,
        MODEL,
        ["line-too-long", "dry_run"],
        per_literal=16,
        path_prefix=prefix,
        scope=scope,
    )
    await repo.symbol_names_for_paths(ORG, NS, ["src/a.py", "src/b.py"])
    await repo.scope_file_count(ORG, NS, MODEL, scope or _scope("globs"), path_prefix=prefix)
    regex = c["scope"] == "regex"
    await repo.grep_chunks(ORG, NS, "needle", regex=regex, path_prefix=prefix, scope=scope)
    await repo.grep_source_chunks_for_span(ORG, NS, "src/a.py", 1, 20, MODEL)
    await repo.source_chunks_for_span(ORG, NS, "src/a.py", 1, 20, MODEL, with_revision=True)
    await repo.source_chunks_for_span(
        ORG, NS, "src/a.py", 1, 20, MODEL, with_revision=True, owner=["symbol-id"]
    )
    if regex:
        # An alternation gets the needle guard in front of match()
        await repo.grep_chunks(ORG, NS, "needle|other", regex=True, path_prefix=prefix, scope=scope)
    await repo.grep_files(
        ORG,
        NS,
        "needle",
        regex=regex,
        case_sensitive=False,
        path_prefix=prefix,
        scope=scope,
    )
    # Code.grep's unit spans, one keyed read with the side-table subquery
    await repo.symbol_spans_by_ids(ORG, NS, ["sym-1", "sym-2"])
    # The coverage claim's test-tree greps, one statement per round
    await repo.grep_files_many(
        ORG,
        NS,
        ["needle", "Class::method"],
        path_prefixes=["tests/queries/0_stateless/", "tests/integration/"],
        limit=15,
    )
    await repo.chunk_contains(ORG, NS, "src/a.py", "needle")
    # A printed message finds its statement; files by name
    await repo.grep_message_chunks(
        ORG,
        NS,
        ["cannot convert string", "to type"],
        path_prefix=prefix,
        scope=scope,
    )
    # The grep scans under a request deadline (break-on-timeout settings)
    await repo.grep_chunks(ORG, NS, "needle", path_prefix=prefix, scope=scope, max_execution_s=1.5)
    await repo.grep_files(ORG, NS, "needle", path_prefix=prefix, scope=scope, max_execution_s=1.5)
    await repo.grep_message_chunks(
        ORG, NS, ["cannot convert string"], path_prefix=prefix, scope=scope, max_execution_s=1.5
    )
    await repo.list_files(
        ORG,
        NS,
        glob_re="^tests/queries/0_stateless/05138_[^/]*$" if c["scope"] == "globs" else "",
        stem="05138_with_fill",
        path_prefix=prefix,
        limit=50,
    )
    # The coverage claim's readers
    await repo.test_map_detail(ORG, NS, ["src/Core/Settings.cpp"], limit=60)
    await repo.coverage_rows_for(ORG, NS, ["src/Core/Settings.cpp"])
    await repo.coverage_files_for(ORG, NS, ["src/Core/Settings.cpp"])
    # The coverage import's retirement reads
    await repo.live_test_pairs(ORG, NS, "coverage")
    await repo.live_coverage_files(ORG, NS)
    await repo.paths_by_stem(ORG, NS, ["Settings", "MergeTreeData"], limit=40)
    await repo.max_stateless_test_number(ORG, NS)
    # The reference sibling next to a test
    await repo.live_paths_present(ORG, NS, ["tests/queries/0_stateless/00001_a.reference"])
    # The test modules named after a Python module
    await repo.test_paths_named(ORG, NS, ["app", "blueprints"])
    # The convention rules' index reads
    await repo.stateless_paths_for_numbers(ORG, NS, ["04652", "04653"])
    await repo.paths_containing(
        ORG, NS, ["tests/queries/0_stateless/00001_a.sql"], "ENGINE = MergeTree"
    )
    # The settings-change history is parsed end to end
    await repo.chunks_of_path(ORG, NS, "src/Core/SettingsChangesHistory.cpp")
    await repo.track_path_chunks(
        ORG, NS, MODEL, ["src/a.py"], ["quota"], [1.5], SMALL_VEC if c["path_prefix"] else None
    )


async def _edges(ch: RecordingCH, c: dict[str, Any]) -> None:
    repo = _repo(ch)
    await repo.edges_for_symbols(
        ORG,
        NS,
        ["s1", "s2"],
        direction=c["direction"],
        edge_kinds=c["edge_kinds"],
        limit=500,
        min_confidence=c["min_confidence"],
        per_match=c["per_match"],
    )
    await repo.edges_for_symbols(ORG, NS, ["s1", "s2"], direction="callers", with_revision=True)
    # The example read: test call sites, a module's own test files first
    await repo.edges_for_symbols(
        ORG, NS, ["s1"], direction="callers", tests_only=True, first_paths=["tests/test_a.py"]
    )
    # The annotation's callee read: the callees the namespace defines, ahead of the cap
    await repo.edges_for_symbols(
        ORG, NS, ["s1", "s2"], direction="callees", per_match=24, own_first=True
    )
    # The review brief's reading order: the calls among its touched definitions
    await repo.call_edges_among(ORG, NS, ["s1", "s2"], limit=2000)
    await repo.live_edges_to_symbols(
        ORG,
        NS,
        ["s1"],
        tier="treesitter",
        edge_kinds=c["edge_kinds"],
        max_confidence=0.9 if c["min_confidence"] else None,
    )
    await repo.live_edges_for_path(ORG, NS, "src/a.py", "treesitter")
    # The round-wide forms of the ingest's per-path reads
    await repo.live_edges_for_paths(ORG, NS, ["src/a.py", "src/b.py"], "treesitter")
    await repo.live_symbols_for_paths(ORG, NS, ["src/a.py", "src/b.py"], "treesitter")
    await repo.live_call_misses_for_paths(ORG, NS, ["src/a.py", "src/b.py"])
    await repo.live_call_guards_for_paths(ORG, NS, ["src/a.py", "src/b.py"])
    # The caller-guard readers (per-path diff, per-chain point read, probe)
    await repo.live_call_guards_for_path(ORG, NS, "src/a.py")
    await repo.call_guards_for_callers(ORG, NS, ["s1", "s2"])
    await repo.has_call_guards(ORG, NS)
    await repo.live_edges_for_path(ORG, NS, "src/a.py", "treesitter")
    await repo.include_edges(ORG, NS)
    # The hierarchies the backfill's edge pass rewrote
    await repo.inherits_written_since(ORG, NS, 1, after="s1")
    await repo.symbol_fan_in(ORG, NS)


async def _prs(ch: RecordingCH, c: dict[str, Any]) -> None:
    repo = _repo(ch)
    before = datetime(2026, 1, 1, tzinfo=UTC) if c["before"] else None
    tf = c["variant"]
    await repo.pr_history_search(ORG, NS, ["quota", "key"], [1.2, 0.4], pool=30, before=before)
    await repo.pr_corpus_stats(ORG, NS, ["quota", "key"], before=before)
    await repo.prs_by_number(ORG, NS, [1, 2])
    await repo.prs_linking_issue(ORG, NS, [1, 2])
    await repo.pr_history_for(ORG, NS, paths=["src/a.py"] if c["before"] else None)
    # code.symbol_history's read of the record as it stood at `before`
    await repo.pr_history_for(ORG, NS, paths=["src/a.py"], before=before)
    # code.pr_check reads the whole ledger: the same four reads without the head bound
    await repo.pr_history_search(ORG, NS, ["quota", "key"], [1.2, 0.4], pool=30, within_head=False)
    await repo.pr_corpus_stats(ORG, NS, ["quota", "key"], within_head=False)
    await repo.prs_linking_issue(ORG, NS, [1, 2], within_head=False)
    await repo.pr_history_for(ORG, NS, paths=["src/a.py"], within_head=False)
    # Where the indexed head sits in the ledger's clock
    await repo.newest_merge_among(ORG, NS, ["a" * 40])
    # Code.pr_check's closed-attempt leg and the merged-pool hydration
    await repo.gh_prs_matching(
        ORG, NS, state="open", tokens=["quota", "key"], paths=["src/a.py"], limit=400
    )
    await repo.gh_prs_matching(
        ORG, NS, state="closed", tokens=["quota"], paths=[], days=180, limit=400
    )
    await repo.merged_prs_full(ORG, NS, [1, 2])
    # The ledger leg of code.blame_range, with and without the namespace's branch predicate
    branch = "master" if c["before"] else ""
    await repo.pr_history_in_window(
        ORG,
        NS,
        "src/a.py",
        since=datetime(2026, 1, 1),
        until=datetime(2026, 2, 1),
        limit=200,
        branch=branch,
    )
    # The churn leg of tracker.test_signal (paths, a prefix, both) and the inverse test map
    await repo.pr_churn_touching(
        ORG, NS, paths=["tests/queries/0_stateless/00001_select_1.sql"], since=datetime(2026, 1, 1)
    )
    await repo.pr_churn_touching(
        ORG, NS, paths=[], prefix="tests/integration/test_keeper/", since=datetime(2026, 1, 1)
    )
    await repo.pr_churn_touching(
        ORG,
        NS,
        paths=["src/a.py"],
        prefix="tests/integration/test_keeper/",
        since=datetime(2026, 1, 1),
    )
    await repo.sources_of_tests(ORG, NS, ["tests/queries/0_stateless/00001_select_1.sql"])
    # Co-change of a definition's file with the change at hand
    await repo.co_change_counts(
        ORG, NS, def_paths=["src/a.py", "src/b.py"], near_paths=["src/c.py"]
    )
    # The convention rules' ledger reads
    await repo.pr_facts(ORG, NS, 1)
    await repo.first_owner_of_paths(
        ORG, NS, ["tests/queries/0_stateless/04652_a.sql"], branch=branch
    )
    await repo.pr_category_census(ORG, NS, "src/Storages", days=365, branch=branch)
    # The missing-merge sweep's page
    await repo.merge_shas_page(ORG, NS, below_pr=100 if c["before"] else 0, limit=500)
    await repo.recent_prs(ORG, NS, days=30, limit=10)
    await repo.items_by_number(ORG, NS, [1, 2])
    # The memory gate dates a number from the whole items sync
    await repo.items_by_number(ORG, NS, [1, 2], within_head=False)
    # The out-of-date check's item states, whatever the indexed head, and its branches'
    # newest merged PRs
    await repo.item_states(ORG, NS, [1, 2])
    await repo.branch_states(ORG, NS, ["feat/x", "fix/y"])
    # The ledger row behind a bisect candidate's marks
    await repo.pr_records_by_number(ORG, NS, [1, 2])
    await repo.gh_item_titles(ORG, NS, [1, 2])
    await repo.pr_churn_for(ORG, NS, ["src/a.py"])
    await repo.pr_churn_ranked(
        ORG, NS, prefixes=("src/",) if c["before"] else (), exclude=("tests/",) if tf else ()
    )
    await repo.pr_file_pairs(ORG, NS)
    await repo.reviewers_by_pr(ORG, NS, [1, 2])
    await repo.top_reviewers(ORG, NS)
    await repo.review_comments_for(
        ORG,
        NS,
        ["src/a.py"],
        exclude_pr=3 if c["before"] else 0,
        humans_only=tf,
        before=before,
    )
    # The review comments on history / blame PR rows, one read
    await repo.review_comments_on_prs(
        ORG,
        NS,
        [1, 2],
        ["src/a.py"],
        lines=(10, 20) if tf else (0, 0),
        bots=["mergify"],
        bot_suffixes=["[bot]"],
    )
    await repo.test_map_for(ORG, NS, ["src/a.py"])


async def _point_readers(ch: RecordingCH, c: dict[str, Any]) -> None:
    repo = _repo(ch)
    tests_flag = c["variant"]
    await repo.get_state(ORG, NS, "k")
    await repo.all_state(ORG, NS)
    # A per-commit payload's second-level read (CommitCache)
    await repo.commit_cache_row(ORG, NS, "commit:diagram:v1:k", commit="a" * 40)
    await repo.is_registered_repository(ORG, NS)
    await repo.registered_repository_namespaces(ORG)
    await repo.live_chunks_for_path(ORG, NS, "src/a.py", MODEL, with_embedding=tests_flag)
    await repo.live_chunk_index_for_path(ORG, NS, "src/a.py", MODEL)
    # A SQL test's live facet rows, the ingest key-diff's read;
    # the tests-for read with one and two facets (the two-facet form takes
    # the count branch past `limit`), and its positive control
    await repo.live_facets_for_path(ORG, NS, "tests/queries/0_stateless/00001_x.sql")
    await repo.tests_for_facets(ORG, NS, [("setting", "dialect")], limit=50)
    await repo.tests_for_facets(
        ORG,
        NS,
        [("error_code", "BAD_ARGUMENTS"), ("function", "arrayJoin")],
        limit=0,
    )
    await repo.facets_present(ORG, NS)
    # A file's live contract facts: the key-diff's read and a deleted file's tombstones
    await repo.live_contracts_for_path(ORG, NS, "src/orders.ts")
    # The `--contract-facets` orphan sweep's read of the paths the index no longer holds
    await repo.orphan_contract_paths(ORG, NS, 1800)
    # The closest-test candidate read (union + whole facet sets)
    await repo.facet_sets_sharing(
        ORG, NS, [("setting", "dialect"), ("engine", "Memory")], limit=400
    )
    await repo.chunks_full_by_ids(ORG, NS, "src/a.py", MODEL, ["c1"])
    await repo.chunks_by_keys(ORG, NS, MODEL, [("src/a.py", "c1")])
    await repo.chunk_spans_for_path(ORG, NS, "src/a.py")
    await repo.live_symbols_for_path(ORG, NS, "src/a.py", "treesitter")
    await repo.live_call_misses_for_path(ORG, NS, "src/a.py")
    await repo.call_misses_for_names(ORG, NS, ["f"])
    await repo.live_call_misses_for_names(ORG, NS, ["f"])
    await repo.live_files_for_path(ORG, NS, "src/a.py")
    # A backfill round's reads: a refused path's file rows, the reuse namespace's vectors
    await repo.live_files_for_paths(ORG, NS, ["src/a.py", "src/b.py"])
    await repo.embeddings_for_paths(
        ORG, NS, embedding_model=MODEL, paths=["src/a.py", "src/b.py"], limit=2001
    )
    await repo.name_candidates(ORG, NS, ["f", "g"])
    await repo.pending_embed_chunks(ORG, NS, MODEL, 3, 100, include_poisoned=tests_flag)
    # The recovery worker's scan for every repo in one statement,
    # keyed above a version watermark, and the keyed FINAL read of what it found
    await repo.pending_embed_keys(
        "code_chunks", [(ORG, NS), (ORG, "n2")], MODEL, 3, 100, min_version=7 if tests_flag else 0
    )
    await repo.pending_embed_keys("code_summaries", [(ORG, NS)], MODEL, 3, 100)
    await repo.pending_embed_rows_by_keys(
        "code_chunks",
        MODEL,
        [
            {
                "org": ORG,
                "namespace": NS,
                "path": "src/a.py",
                "chunk_id": "00000000-0000-0000-0000-000000000001",
            }
        ],
        3,
    )
    await repo.pending_embed_rows_by_keys(
        "code_summaries",
        MODEL,
        [{"org": ORG, "namespace": NS, "scope_type": "file", "scope_path": "src/a.py"}],
        3,
    )
    await repo.symbols_by_name(ORG, NS, "f")
    await repo.functions_for_paths(ORG, NS, ["src/a.py"], with_extent_only=tests_flag)
    # code.impact pairs a diff's new side on the parser tier's rows alone
    await repo.functions_for_paths(ORG, NS, ["src/a.py"], source_only=True)
    revisions = {"src/a.py": "a" * 40}
    await repo.functions_for_paths(
        ORG, NS, ["src/a.py"], with_extent_only=tests_flag, with_revision=True
    )
    await repo.function_chunk_starts(
        ORG, NS, MODEL, [("src/a.py", "symbol-id", 2)], revisions=revisions
    )
    await repo.outline_for_path(ORG, NS, "src/a.py")
    await repo.class_skeleton_chunk(ORG, NS, "src/a.py", "Klass")
    await repo.scip_covered_paths(ORG, NS, ["src/a.py"])
    # Code.verify_citations file rows + chunk spans per cited path
    await repo.file_rows_for_paths(ORG, NS, ["src/a.py", "src/b.py"])
    await repo.chunk_spans_for_paths(ORG, NS, ["src/a.py", "src/b.py"])
    await repo.paths_by_suffix(ORG, NS, ["Parsers/ASTSetQuery.cpp", "configs/keeper.xml"])
    await repo.types_for_paths(ORG, NS, ["src/a.py"])
    await repo.chunk_hashes_for_symbols(
        ORG, NS, ["s1"], rows=[{"symbol_id": "s1", "path": "src/a.py", "start_line": 3}]
    )
    await repo.symbol_ids_for_names(ORG, NS, ["f"])
    await repo.symbols_fuzzy(ORG, NS, "quo")
    await repo.symbols_by_ids(ORG, NS, ["s1"])
    # The commit refresh's reached set, path-only
    await repo.symbol_paths_by_ids(ORG, NS, ["s1"])
    await repo.paths_under_prefix(ORG, NS, MODEL, "src/")
    await repo.code_corpus_stats(ORG, NS, ["quota"])
    await repo.chunks_for_paths(ORG, NS, MODEL, ["src/a.py"])
    await repo.top_summaries(ORG, NS, MODEL, module_prefix="src/" if tests_flag else "")
    await repo.context_pack(ORG, NS, 1)
    await repo.list_context_packs(ORG, NS, limit=10, offset=0, pr_number=1 if tests_flag else 0)
    # The review brief's point read and the two reads a miss
    # builds from, keyed by PR number or by merge commit
    await repo.review_brief(
        ORG, NS, pr_number=1 if tests_flag else 0, merge_sha="" if tests_flag else "a" * 40
    )
    await repo.review_brief(ORG, NS, pr_number=1, merge_sha="a" * 40)
    await repo.pr_merge_facts(
        ORG, NS, pr_number=1 if tests_flag else 0, merge_sha="" if tests_flag else "a" * 40
    )
    # The ingest's read of the change it is indexing, which the head does not hold yet
    await repo.pr_merge_facts(ORG, NS, pr_number=1, within_head=False)
    # The linked fixes' merge commits, one statement; the fix a bisect blames from
    await repo.merge_commits_of(ORG, NS, [1, 2])
    await repo.merge_commit_of(ORG, NS, 1)
    # The oldest merge a why answer's blame starts from, on any branch and on one
    await repo.ledger_horizon_row(ORG, NS, branch="" if tests_flag else "main")
    # The history walk's held PRs for one UTC day
    await repo.pr_numbers_merged_on(ORG, NS, date(2026, 1, 1))
    # The bisect scan's window over the ledger
    await repo.prs_touching_in_window(
        ORG,
        NS,
        paths=["src/a.py"],
        dirs=["src/Storages/"],
        before=datetime(2026, 2, 1),
        after=datetime(2026, 1, 1),
        limit=50,
    )
    # An open PR's head on the items ledger — the PRs the mirror
    # fetches heads for, the rows the worker fills, the carry-forward read, and
    # the one row an open brief takes its title from
    await repo.open_pr_numbers(ORG, NS, limit=100)
    await repo.open_pr_heads(ORG, NS, limit=100)
    # The run-link resolver's ledger reads: the PRs whose head is a pending commit, the
    # merged PRs of the pending commits' branches, and the merge facts of the PRs a rule
    # may name with the merge commits among the trunk's pending shas
    await repo.prs_by_head_sha(ORG, NS, ["a" * 40, "b" * 40])
    await repo.prs_by_head_refs(ORG, NS, ["feat/x", "fix/y"], datetime(2026, 1, 1))
    await repo.pr_merges(ORG, NS, prs=[1, 2], shas=["a" * 40])
    # A pass whose pending commits no rule names a PR for, as direct pushes: the trunk's
    # shas alone
    await repo.pr_merges(ORG, NS, prs=[], shas=["a" * 40])
    # run.get's and a run report's merge facts, by PR number alone
    await repo.pr_merges(ORG, NS, prs=[1, 2], shas=[])
    await repo.open_prs_for_head_fill(ORG, NS, limit=10)
    await repo.pr_heads_by_number(ORG, NS, [1, 2])
    await repo.gh_pr_head(ORG, NS, 1)
    # Whether a PR whose pull head the mirror still holds was merged after the head
    await repo.merged_past_head(ORG, NS, 1)
    # The branch ledger's merged backports of one upstream PR
    await repo.backport_prs_titled(ORG, NS, 1)
    await repo.symbol_names_present(ORG, NS, ["DB::IColumn::insert", "loadDataParts"])
    # The hunk-level presence read — the enclosing functions and
    # the chunks carrying one of the patch's lines, on the path range
    await repo.chunks_for_patch(
        ORG,
        NS,
        ["src/DataTypes/IDataType.cpp"],
        ["IDataType::getSubcolumnInfo"],
        ["getSubcolumnNameForStream(subpath,"],
    )
    await repo.caller_counts(ORG, NS, {"s1": "s1", "s2": "s1"})
    # code.test_gate's file neighbours: the test files calling a file's other definitions
    await repo.test_files_calling(ORG, NS, {"s1": "s1", "s2": "s1"}, limit=4)
    await repo.coverage_gaps(ORG, NS)
    await repo.coverage(ORG, NS)
    await repo.index_errors(ORG, NS, limit=10)
    await repo.recent_indexed_commits(ORG, NS, limit=10)
    await repo.symbol_definition_sites(ORG, NS)
    await repo.live_symbol_stats_ids(ORG, NS)
    await repo.symbol_stats(ORG, NS, ["s1"])
    # The first-pass check and the two index_status fields
    await repo.graph_stats_state(ORG, NS)
    # Its fallback for a namespace with no published summary
    await repo.symbol_stats_newest(ORG, NS)
    # The count the pass publishes as the stats summary
    await repo.symbol_stats_summary(ORG, NS)
    # The precomputed risk row's point read and the two reads
    # its builder adds (every tested path, keyed or namespace-wide; chunk spans)
    await repo.unit_risk_rows(ORG, NS, ["u1"])
    # The weekly leg's resume read and the two index_status fields
    await repo.unit_risk_path_stamps(ORG, NS)
    await repo.unit_risk_summary(ORG, NS)
    await repo.tested_paths(ORG, NS, ["src/a.py"] if tests_flag else None)
    await repo.chunk_units_for_paths(ORG, NS, MODEL, ["src/a.py"])
    await repo.top_symbol_stats(
        ORG, NS, path_prefix="src/" if tests_flag else "", include_tests=tests_flag
    )
    await repo.live_file_hashes(ORG, NS)
    await repo.live_summary_rows(ORG, NS, MODEL)
    await repo.live_summary_rows_other_models(ORG, NS, MODEL)
    await repo.unit_signals(ORG, NS, ["u1"])
    await repo.trace_by_run_id(ORG, NS, "run-1")
    await repo.get_scip_batch(ORG, NS, "b1")
    await repo.pending_scip_batches(refused=["held"])
    await repo.scip_parts(ORG, NS, "b1")
    await repo.scip_parts_received(ORG, NS, "b1")
    await repo.table_counts(ORG, NS, fingerprint="fp" if tests_flag else None, max_age_s=0.0)
    await repo.chunk_embed_coverage(ORG, NS)


async def _diagram(ch: RecordingCH, c: dict[str, Any]) -> None:
    """code.diagram's module reads: the directory tree, the call edges out of the scope
    (the root scope reads them with no path predicate) and the callees' paths."""
    repo = _repo(ch)
    prefix = c["prefix"]
    await repo.module_tree(
        ORG, NS, prefix=prefix, base=prefix, depth=2, indexed=("src/", "lib/"), limit=5000
    )
    await repo.module_call_edges(ORG, NS, prefix=prefix, base=prefix, depth=2, limit=200_000)
    await repo.callee_paths(ORG, NS, prefix=prefix, limit=200_000)


async def _cross_repo(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The cross-repository reads of code.callers and code.impact given a repository
    group, and the contract edges between a group's members."""
    repo = _repo(ch)
    members = [NS, f"{NS}-web"]
    await repo.target_facets(ORG, NS, ["app/orders.py", "acme/orders/v1/orders.proto"])
    await repo.package_exports(ORG, NS)
    await repo.route_sites(ORG, NS)
    await repo.lines_naming(ORG, NS, MODEL, [("app/urls.py", 3), ("app/urls.py", 9)], "list_orders")
    await repo.match_contract_keys(
        ORG, members, ["^GET /v1/orders/{}", "proto:acme.orders.v1.OrderRequest"]
    )
    await repo.consumer_kinds_present(ORG, members)
    await repo.site_lines(ORG, MODEL, [(f"{NS}-web", "src/orders.ts", 12)])
    await repo.provider_facets(ORG, members)
    await repo.consumer_counts(
        ORG, members, ["^GET /v1/orders/{}"], ["npm:@acme/sdk", "pypi:acme.orders"]
    )


async def _agent_use(ch: RecordingCH, c: dict[str, Any]) -> None:
    """code.agent_use's reads: the scope's activity, org-wide or within its namespaces,
    then every report statement over one scope; code.agent_sessions' list, page 1 and a
    later page; and code.session_timeline's reads of one session, its namespaces
    org-wide or among the readable ones."""
    from server.code.domain.agent_use import ReportQuery, Window
    from server.code.domain.clients import REPORT_CLIENTS
    from server.code.domain.session_timeline import SessionQuery

    repo = _repo(ch)
    window = Window(since=datetime(2026, 1, 1, tzinfo=UTC), until=datetime(2026, 1, 29, tzinfo=UTC))
    named = [NS, f"{NS}-26-1"] if c["scope"] == "named" else None
    await repo.scope_activity(ORG, window, REPORT_CLIENTS, namespaces=named)
    q = ReportQuery(
        org=ORG,
        namespaces=(NS, f"{NS}-26-1"),
        repos=("acme/api", "acme/api"),
        clients=REPORT_CLIENTS,
        window=window,
    )
    await repo.funnel_rows(q)
    await repo.answer_outcome_rows(q)
    await repo.top_answer_paths(q)
    await repo.direct_call_rows(q)
    await repo.mcp_follow_rows(q)
    await repo.session_counts(q)
    await repo.legacy_shunt_count(q)
    await repo.has_own_rows(q, ["alice"])
    await repo.has_rows_before(q)
    after = (datetime(2026, 1, 20, tzinfo=UTC), "sess-1") if c["scope"] == "named" else None
    await repo.session_list(
        ORG,
        window,
        REPORT_CLIENTS,
        namespaces=list(q.namespaces),
        admin_ns=[NS],
        own=["alice"],
        after=after,
        limit=51,
    )
    await repo.session_namespaces(ORG, "sess-1", window, readable=named)
    session = SessionQuery(
        org=ORG,
        session_id="sess-1",
        window=window,
        namespaces=(NS, f"{NS}-26-1"),
        admin_ns=(NS,),
        own=("alice",),
        client="claude-code" if c["scope"] == "named" else "",
    )
    await repo.session_events(session)
    await repo.session_traces(session)
    await repo.unattributed_calls(
        ORG,
        first=window.since,
        last=window.until,
        namespaces=[NS],
        actors=["alice"],
        admin_ns=[NS],
        own=["alice"],
    )


async def _repo_directory(ch: RecordingCH, c: dict[str, Any]) -> None:
    """The grouped "does anyone maintain it" read the repo
    list adds to its directory state (server/code/app/context.py)."""
    from server.code.app.repos import _maintained_entries

    await _maintained_entries(ch, [(ORG, NS), (ORG, f"{NS}-26-1")])


async def _bundle(ch: RecordingCH, c: dict[str, Any]) -> None:
    """code.read's scope bundle: the files under a prefix, their declarations, and the
    per-directory token counts of count_only."""
    from server.code.api.models_navigation import OUTLINE_DEFAULT_KINDS
    from server.code.domain.dir_scope import base_dir

    repo = _repo(ch)
    prefix, indexed = "src/", ("src/", "lib/")  # bound parameters: no value moves a shape
    await repo.files_under_prefix(ORG, NS, prefix=prefix, indexed=indexed, limit=2_001)
    await repo.outline_rows_for_paths(
        ORG, NS, ["src/a.py", "src/b.py"], kinds=OUTLINE_DEFAULT_KINDS, max_rows=8_726
    )
    await repo.prefix_token_counts(
        ORG,
        NS,
        prefix=prefix,
        base=base_dir(prefix),
        indexed=indexed,
        max_file_bytes=8_000_000,
        limit=200,
    )


async def _run_links(ch: RecordingCH, c: dict[str, Any]) -> None:
    """`loom.code_run_links`: the link set `record` builds on, a run's links as run.get
    lists them (in its repository, and across them for a run whose live state is gone),
    the runs of PRs and of direct pushes, the markers the resolver and the trailer step
    read, and the resolver's pending scan from the start and after its cursor."""
    from server.code.store import run_links

    repo_id = "abc1234567"
    await run_links.link_set(ch, ORG, repo_id, NS, "r1", ["a" * 40], pending=True)
    await run_links.for_run(ch, ORG, NS, "r1", repo_id)
    await run_links.for_run(ch, ORG, NS, "r1", "")
    await run_links.for_prs(ch, ORG, repo_id, [1, 2])
    await run_links.direct_for_shas(ch, ORG, repo_id, ["a" * 40])
    await run_links.markers_for_runs(ch, ORG, repo_id, [(NS, "r1"), ("team", "r2")])
    await run_links.markers_for_prs(ch, ORG, repo_id, [1, 2])
    await run_links.pending(ch, ORG, repo_id, None)
    await run_links.pending(ch, ORG, repo_id, (datetime(2026, 1, 1, tzinfo=UTC), NS, "r1", "a"))


def cases() -> list[Case]:
    return [
        Case("code_context.repo_directory", "server.code.app.context", _repo_directory, {}),
        Case(
            "code_repo.search",
            MODULE,
            _search,
            {
                "scope": ("none", "globs", "regex"),
                "path_prefix": (False, True),
                "token_gate": ("words", "underscores"),
            },
        ),
        Case(
            "code_repo.edges",
            MODULE,
            _edges,
            {
                "direction": ("callees", "callers"),
                "per_match": (None, 12),
                "min_confidence": (0.0, 0.7),
                "edge_kinds": (None,),
            },
        ),
        Case("code_repo.prs", MODULE, _prs, {"variant": (False, True), "before": (False, True)}),
        Case("code_run_links.reads", "server.code.store.run_links", _run_links, {}),
        Case("code_repo.point_readers", MODULE, _point_readers, {"variant": (False, True)}),
        Case("code_repo.diagram", MODULE, _diagram, {"prefix": ("", "src/")}),
        Case("code_repo.cross_repo", MODULE, _cross_repo, {}),
        Case("code_repo.agent_use", MODULE, _agent_use, {"scope": ("org", "named")}),
        Case("code_repo.bundle", MODULE, _bundle, {}),
    ]
