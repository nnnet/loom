---
title: PR history and regression candidates in ClickHouse Loom
description: Inspect merged PRs, review comments and regression candidates in ClickHouse Loom. History collection is opt-in, and candidate rankings do not prove causation.
seo:
  title: PR history and regression candidates
---

# History, PRs and releases

ClickHouse Loom's PR-history operations need merged-PR history. The `code_pr_history`
worker is off by default (`LOOM_CODE_PR_HISTORY_ENABLED`).

Loom's PR plane answers "how did the code get here". It lives in the same code namespace
as the index, so a history answer joins a merged PR's files against today's symbols,
callers and tests in one read, with no GitHub call at question time. A team's issue and
incident records join in through a linked [tracker](../tracker/overview.md).

## Before you start

| Capability                      | Needs                                                                                                                                                                                                                                                                                                                                                                                                                                    | Without it                                                                                                                                                                                                          |
| ------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Reading order of a review brief | The repository in the code index, and a brief Loom can serve (stored, or built on the read from the PR ledger or the mirror). The steps' conventions need the PR's files and diff: a merged PR's row in the PR ledger (`LOOM_CODE_PR_HISTORY_ENABLED`) and its merge commit in the repository's git mirror on the host that answers (the read starts no clone), an open PR's head in that mirror, or the files and diff the caller posts | The brief keeps its stored order, and a server that does not order it names `order` in `ignored_args`. Without the PR's files or diff, no step has conventions and `reading_causes` names `conventions_unknown:<n>` |
| Why a line exists               | The repository in the code index, PR history on (`LOOM_CODE_PR_HISTORY_ENABLED`), and a host whose PR history Loom reads (GitHub or Forgejo)                                                                                                                                                                                                                                                                                             | [`code.why`](../../reference/operations/code.md#codewhy) answers `verdict: unknown` with cause `pr_history_off` or `repo_not_indexed`                                                                               |

The runs linked to a pull request ([runs linked to a PR](#runs-linked-to-a-pr)) come from
clients that report commits or a pull request number to `run.progress` or `run.complete`,
such as the Claude Code and Codex plugins
([commits and pull requests](../runs.md#commits-and-pull-requests),
[client coverage](../runs.md#client-coverage)), a CI job or an SDK run, and from a
`Loom-Run:` trailer in a merged pull request's body or in the commit that landed it
([the Loom-Run trailer](../runs.md#the-loom-run-trailer)). A run is listed only to a
reader of its namespace, and only where the code namespace read has its repository
configured.

## The PR plane

| Table                     | Holds                                                                                                              | Filled by                                                                                                                                                                                                                        |
| ------------------------- | ------------------------------------------------------------------------------------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `loom.code_pr_history`    | one row per merged PR of the namespace's branch: number, title, author, labels, files, linked issues, merge commit | the `code_pr_history` worker, back to `LOOM_CODE_PR_BACKFILL_MONTHS` (GitHub: with a token)                                                                                                                                      |
| `loom.code_pr_reviews`    | inline review comments of merged PRs                                                                               | the same worker (`LOOM_CODE_PR_REVIEWS_ENABLED`, default on; needs a token)                                                                                                                                                      |
| `loom.code_gh_items`      | issues and PRs in any state, open PRs with the files their head touches                                            | the same worker (`LOOM_CODE_GH_ITEMS_ENABLED`, default on; skipped anonymously)                                                                                                                                                  |
| `loom.code_backport_gaps` | the nightly set-wide backport report                                                                               | the `code_backport_gaps` worker                                                                                                                                                                                                  |
| `loom.code_run_links`     | the commits runs made and the pull requests they resolved to, one row a commit                                     | `run.progress` and `run.complete`; the `code_pr_history` worker resolves pending commits to merged PRs and records the runs a PR's `Loom-Run:` trailer names ([commits and pull requests](../runs.md#commits-and-pull-requests)) |

The worker uses `LOOM_CODE_GITHUB_TOKEN` or the entry's `github_token`, else GitHub's
anonymous rate limit. A release-branch namespace holds the PRs merged into that branch,
so "what changed on 2.4" reads the 2.4 namespace. A Forgejo entry's first sync starts
at the oldest day of `LOOM_CODE_PR_BACKFILL_MONTHS` (12) and reads forward. A GitHub
entry's sync reads the newest PRs since its cursor, so after the syncs each pass walks a
GitHub entry with a token back through that window, a day at a time from where the last
walk stopped. The walk reads at most `LOOM_CODE_PR_BACKFILL_PRS_PER_HOUR` (800) PRs an
hour across all entries, each counted as it is read, which leaves most of a token's 5,000
requests an hour to the syncs, and sends a token's search requests (one per 100 PRs of a
day) at most one every 2.5 seconds, under GitHub's 30 a minute. It does not read a day's
PRs the ledger already holds, so the days the sync filled cost their searches only, and
when the hour's share, the pass budget or a GitHub error stops the walk inside a day, it
keeps the PRs it read and the next pass reads the rest. A rate limit stops the walk on
that token until the next pass, a day GitHub fails is read again an hour later, and a
namespace being erased is not walked. A GitHub entry without a token is not walked:
`loom code backfill-prs` runs the same walk on the anonymous limits, resuming at its
cursor on each run until the window is done
([code index operations](../../operations/code-index-operations.md#first-index)).

### History stays inside the indexed head

The worker fills `loom.code_pr_history` from the forge up to now, and the mirror follows
its branch, whatever commit the index is at. A namespace that indexes an older commit (a
release branch, a pinned deployment, a bisect checkout) holds changes its code does not
have, such as a later fix and the test it added.

A namespace therefore answers about a change only when its indexed head contains it. A
change outside the head answers as one Loom has no record of: the same empty answer, with
nothing that says the change exists. Two checks decide, one per source.

- **The ledger.** The ingest pass, and `loom code backfill` for the commit it indexed,
  find the newest ledger change among the head's first-parent commits and publish its
  merge time as the `history_until` state row; a change merged after that time is not
  read. The bound is the forge's recorded merge time, not the head's committer time: a
  forge records a merge a second or more after the merge commit is made, and tens of
  minutes after it under a merge queue. The head's committer time is used only when the
  ledger names none of the head's last 200 first-parent commits.
- **The mirror.** A commit a caller names, or one the mirror's history names for a PR,
  counts when it is the indexed head or an ancestor of it. The mirror answers with
  `git merge-base --is-ancestor`, remembered per commit and head.

The issue and PR mirror (`code_gh_items`) follows the forge as the ledger does. A PR it
records as merged after `history_until` is not read by its number: `code.history`
(`numbers`), `code.verify_citations` (a `#N` citation) and the number lookups of memory
grounding answer as for a number nobody recorded. An issue is not a change and an
unmerged PR is outside every head, so both are read whole. One read takes the whole
mirror: the `as_of` gate of memory grounding
(`LOOM_MEMORY_ASK_PR_TEMPORAL_GATE`) asks when a number was opened, which is the
forge's fact at any head, so a memory citing a PR opened after the anchor is dropped
whether or not the index holds its merge.

| Reads                                                                                                                                                                                                                                                                                                     | Bound                                                                                                                                        |
| --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------- |
| the history leg and history section of `code.search`, `code.history`, `code.symbol_history`, `code.impact`, `code.context_pack`, co-change, churn, the test map's co-change rows, review comments on a path                                                                                               | the indexed head                                                                                                                             |
| a merged PR by number or merge commit: `code.review_brief`, `code.history` (`numbers`), `code.conventions` (`pr_number`), `code.backport_gap`, `code.first_build`, `code.context_pack` and `code.context_packs` (`pr_number`), `code.verify_citations` (`pr_number`), `code.bisect_candidates` (`fix_pr`) | the indexed head                                                                                                                             |
| a commit: `code.verify_citations`, `code.test_gate`, `code.tests_for`, the names of `code.edit_context` and the `lead` block of `code.symbol` and `code.grep` (`at_commit`), `code.bisect_candidates` (`bad_sha`), `code.first_build` (`sha`)                                                             | the indexed head                                                                                                                             |
| a window: `code.blame_range`, the scan of `code.bisect_candidates`, `code.backport_gaps`                                                                                                                                                                                                                  | the indexed head, for the window's ends and for the changes inside it                                                                        |
| `code.index_status` with `commit`, `code.coverage.watch`                                                                                                                                                                                                                                                  | `ready` turns true when the index reaches the commit; until then the commit reads as one the mirror does not hold                            |
| `code.pr_check`                                                                                                                                                                                                                                                                                           | none: a later duplicate is a duplicate                                                                                                       |
| an unmerged change in the mirror: `open: true` on `code.review_brief`, the post-image of `pr_number` on `code.symbol`, `code.callers`, `code.callees` and `code.impact`, `head_sha` on `code.conventions`                                                                                                 | read against the indexed head while the change is unmerged or merged inside it; one merged after it reads as a head the mirror lacks (below) |
| a change the caller sends: `pr_files` and `pr_diff` on those reads, `files` and `diff` on `code.conventions` and `code.test_gate`                                                                                                                                                                         | none: it is the caller's own, read as sent against the indexed head                                                                          |

The mirror keeps a PR's `refs/pull/N/head` after the merge, so a read of an unmerged
change by `pr_number` first asks whether the PR was merged after the indexed head. It
was when its head is on the namespace's branch outside the indexed head, or when the
ledger or the issue and PR mirror records its merge after `history_until` (a squash or a
rebase leaves the head off the branch). Such a PR answers as one whose head the mirror
lacks (`head_not_in_mirror`), on `code.review_brief` with `open: true` and on the
post-image of `code.symbol`, `code.callers`, `code.callees` and `code.impact`.
`code.conventions` places a `head_sha` the same way, with the `pr_number` sent beside
it: a commit on the branch outside the indexed head, or the head of a PR recorded as
merged after it, is read as a commit the mirror lacks. A post-image the caller sends
(`pr_files`, `pr_diff`) is the caller's own and is read as sent; its brief takes a title
and an author from the issue and PR mirror only for a PR that mirror does not record as
merged after `history_until`.

A failed read of the PR head or the branch tip in the mirror, of the state or of the records
places nothing, so the head is not read. The server logs the failure as a warning, and the
response lists it in `degraded`: `code_index: pr_head_unread` for a read by `pr_number`,
whose overlay is then off with `error`; `git_mirror: open_head_unread` for an open PR's
brief; `code_index: head_unplaced` for `code.conventions`, which answers with its
diff-dependent rules `unknown` and the note `head_sha not placed`, and does not read the
ledger's merge commit in the head's stead.

Each such read places its head again, ahead of any cached post-image. One git process
reads the PR head and the branch tip, and the mirror answers an ancestry question once
per pair of commits, so a head, a branch tip and an indexed head that stand still cost
that one process. The indexed head and the merge records are read every time, since
either changes while the mirror stands still.

An open read that builds no brief names why in `overlay_note`: the mirror's gap
(`no_git_mirror: ...` or `no_git_history: ...`), `head_not_in_mirror`, `no_merge_base`
(noted `git_mirror: brief_missing (no_merge_base)`), `no_repo_entry`, or `error` for a
failed read of the PR head, the branch tip or the merge base (noted
`git_mirror: open_head_unread`, `git_mirror: branch_tip_unread` or
`git_mirror: merge_base_unread`); otherwise it is '' (a failed build is named in
`degraded`).

`code.blame_range` and `code.first_build` also answer across the branches of one
repository. For them a commit counts when the indexed head of the addressed namespace
contains it, or the indexed head of another namespace of the same repository that the
caller may read: a release-branch commit asked of the trunk, which that branch's own
namespace would answer too. `code.first_build` does not ask the tracker for the builds
of a change the ledger or the mirror holds outside those heads. The default start of a
`code.blame_range` window, the oldest release cut, counts only inside the addressed
namespace's own head.

A namespace at its branch tip reads the whole ledger and every commit of its branch:
each is inside the head. The `history_until` row is resolved again on every ingest pass,
so a change the ledger learns after the index reached its commit is inside the bound one
pass later. The `code_graph_stats` pass resolves it too, before it mines the test map's
co-change rows, and retires the rows the ledger inside the head no longer yields. A pass
reads 20,000 co-change pairs at most, the most co-changed first; a ledger that yields
that many is read in part, so the pass adds the pairs it read and retires nothing. A
namespace neither a pass nor a backfill has published for reads the whole ledger, and
one with nothing indexed has no head to stay inside. `pr_leg_before` on `code.search`
pins the history leg to an earlier instant on top of the bound.

## Forgejo hosts

An entry in `LOOM_CODE_REPOS_JSON` with `"forge": "forgejo"` and an HTTPS or SSH
`git_remote` reads its merged PRs from that host's REST API (`https://<host>[:port]/api/v1`)
into `loom.code_pr_history`; the Repositories page does not set `forge`. The entry's
`github_token` is then the host's access token (scope `read:repository`; a public
repository reads without one), never `LOOM_CODE_GITHUB_TOKEN`, which is not sent to a
Forgejo host. The entry's `repo` is `host/owner/name`; its PR links are built from
`git_remote`, port included. `backfill-prs` sorts by close time (`sort=recentclose`), which needs
Forgejo 12 or later. Review comments, the issue mirror and open-PR heads stay GitHub-only. The API has no target-branch filter and
no merged-date search, so the branch is matched on each PR's `base.ref` and
`backfill-prs` walks closed PRs newest close first back to
`LOOM_CODE_PR_BACKFILL_MONTHS`, resuming after the close time it stopped at.

## Which op answers which question

| Question                                                                    | Op                                                                                       |
| --------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------- |
| Brief me on this PR, or on the change I am about to make                    | `code.context_pack` (`pr_number` or `task`; `sections` keeps only the blocks you act on) |
| Which merged PRs touched this symbol or path, and what did reviewers say?   | `code.history`, `code.symbol_history`                                                    |
| Which merged PRs last touched these lines, between release A and B?         | `code.blame_range`                                                                       |
| Why do these lines exist: which PRs, runs and decisions are behind them?    | `code.why` ([why a line exists](#why-a-line-exists))                                     |
| What did reviewers check on this merged PR? What do they usually check?     | `code.review_brief`, `code.conventions`                                                  |
| In what order do I read this PR's changed functions, and what governs each? | `code.review_brief` with `order: "reading"` ([reading order](#reading-order))            |
| Which runs made this PR, and what did they decide and check?                | `code.review_brief` `runs`, `code.history` ([runs linked to a PR](#runs-linked-to-a-pr)) |
| Before I open a PR: does one like it already exist?                         | `code.pr_check`                                                                          |
| Which merged PRs could have introduced this bug?                            | `code.bisect_candidates`                                                                 |
| Which release branches still carry the bug a fix removed?                   | `code.backport_gap` (one fix), `code.backport_gaps` (every labelled fix)                 |
| How do two branches differ, and which others change the same code?          | `code.branch.diff` (`overlaps` for the others)                                           |
| Which CI build first carried this commit?                                   | `code.first_build`                                                                       |

Arguments are in the [operations reference](../../reference/operations.md#code).

### History of a symbol, a path or a line range

`code.history` lists the merged PRs that most recently touched a symbol (`name` or
`symbol_id`), a `path`, or given PR `numbers`: number, title, author, labels, and up to
`reviews_per_pr` (default 3, `0` = none) human review comments on that file. For a symbol
or a path, `limit` (default 5, at most 50) and `offset` (at most 10,000) page back through
the PRs of its files (every file that defines a name), newest first; a `numbers` lookup
answers in one page of up to `limit` PRs and refuses `offset`. Each row lists `runs`, up
to five runs linked to its PR in namespaces you read, ordered by start: each run's
`run_id`, `namespace`, `pr_number`, `agent`, `client`, `started_by`, `started_at`,
`outcome`, `presence_only`, `link_source` and the first 200 characters of its `goal`
([runs linked to a PR](#runs-linked-to-a-pr)).
`code.symbol_history` narrows this to one function's regression history: the PRs that
touched its span, their linked issues and reverts, and the review comments inside it. A PR
names the function (`named_prs`, and `named_fix_prs` for a fix) when the tracker record's
diff names it, or, without that record, when a review comment falls inside the span. Here a
title or description that holds the function's name does not name it: text about its class,
another class's member of the same name or a quoted error message holds it too. So without
that record, a fix whose title names the function counts as a fix of its file (`fix_prs`),
which makes no regression gap in a review brief. The op's `regression_prs` names up to three
PRs behind the summary's `named_fix_prs`, `reverts` and `caused_issues`, read from the whole
window whatever `limit` serves. Each carries its title as the one-line cause, its merge date
and `kinds` (`fix`, `revert`, `caused_issue` with the issue numbers). A fix says `fix_by`:
`title` when its title says fix, crash, regression and the like, or `linked_issue` when it
is counted only for closing an issue, which a feature or performance PR does too. A PR
behind more of the counts comes first, then every entry before a `linked_issue` fix, then a
fix before a revert before a PR issues trace back to, then the newest. When the PR changed
test files, `test_gate` holds the `code.test_gate` arguments (`org`, `namespace`, `files`)
that list how to run up to four of them in the namespace the history was read from: first
those `code.test_gate` has a run recipe for (its built-in ones and
`code_test_gate_run_templates`), then files named as tests, then fixtures that are tests
only by their directory, with one file of each run command (such as one suite's directory)
before a second of it. They are the paths the ledger lists for the PR, so one it deleted or
a later PR renamed may be gone. The record is the PR ledger's; a test file is one
`code.test_gate` counts as a test (a test directory, or a test file name in the languages it
lists).

With `before` (ISO-8601, or a relative time such as `30 days ago`), `code.symbol_history`
reads the record as it stood then: the PRs merged before it, the review comments left on
them before it, a PR's tracker fixes, and the issues traced to a PR that the items sync
records as opened before it. The tracker's own time on a link is when it recorded the
link, which a backfill sets long after the event, so it is not read. A traced issue of
another repository, or one the items sync does not hold, has no known time and is left
out, as are the open issues that name the function, which are today's. When the read of
the issues' opening times fails, every traced issue is left out and `causes` names
`issue_times_unread`. When the issue was traced to the PR is not recorded, so a traced
issue opened before the bound counts even if the tracing came later. The function is
still the indexed head's definition, and a read sees no PR older than the ledger's first.
The answer's `before` is the bound as the read applies it, in UTC to the second
(`2024-05-01T12:00:00Z`).

`code.blame_range` takes a `path`, a line range (at most 400 lines) and a window as
release versions (`from_version`, `to_version`) or commit shas. It combines the PR
ledger's file lists in the window (a floor) with `git blame -w -M -L` on the mirror,
each blamed commit mapped to its PR. On a release-branch namespace it also reads the
trunk namespace's ledger, only when the caller may read the trunk; otherwise the
trunk's rows are left out and `legs.ledger.skipped` names it. A release version
resolves to its branch namespace's indexed head when the caller may read that
namespace, else through the mirror's branch or `-new` tag. A window end read from the
mirror (a sha, a tag, a branch) resolves only
[inside an indexed head](#history-stays-inside-the-indexed-head), the first of a
version's refs that is; one outside answers `window_unresolved`, as a ref the mirror
does not have.

- `stage: "introduced"` (default) demotes backports, reverts and whitespace- or
  rename-only touches, and promotes a PR that names the enclosing function, drew a
  review comment inside it, or whose linked issue names the words in `mentions`.
- `stage: "last_touched"` keeps the blame order.

The answer is exact for "last touched", never for "introduced the bug"; its `note` says
so.

### Review briefs and conventions

`code.review_brief` reads the brief the ingest built when the PR merged: the class of
every changed file, the touched functions with their callers and fan-in, the tests that
cover them, and what reviewers said. The `history` section reads each touched function's
record by its file and name (`path:symbol`), so a name many files define, such as a C++
`REGISTER_FUNCTION`, reads the record of the PR's own definition. A path or name the
`path:symbol` form does not parse, such as a path without an extension or with `[`, or a
name such as `(anonymous namespace)::f`, reads the bare name, as does a form past the
op's 300-character name bound; a record of another file's definition is `unknown`.
A row whose counts make the section `regressions` carries that record's `regression_prs`,
so the brief names the earlier fixes, reverts and culprit PRs with their test files; a
brief stored by an earlier build has the counts without it. When a tracker namespace a
record may rest on, the one bound to the code namespace or the one the record says it
read, is restricted, the brief carries the counts without `regression_prs`, as it leaves
that tracker out of its `qa` section. When its classification cannot be read, the brief
leaves them out too and is not stored, so the next read builds it again. When a read the
touched functions rest on fails, they may be short or wrong: the brief's `code.impact` read
(raised, or held a read back: `new_side_failed`, `placement_pending`), the drift read (a
line may land on another definition) or the PR's diff: `git_diff:<error>`,
`git_rev_parse:<error>` when the merge's first parent is unread, or `git_diff:unread` when
an open PR's diff is empty though it changed files. When a read they are ranked by fails
(the function rows, the caller counts or the fan-in, `fan_in:<error>`), the section may read
the records of other functions than a full read would. The section lists that read in
`failed` beside the records it read, so the brief is not stored. With no touched function,
the section is `failed`, where a PR that touches no function the index holds has an `empty`
section with verdict `no_symbols`.

The rows are ordered by what the PR changed. A regression PR that last touched lines this PR
deletes or replaces in the row's file carries `lines_blamed`, the lines the `blame` section
blames on it in that file summed over its ranges, and comes first in its row, and a row with
one comes first. That count is a floor: it covers only the candidates the `blame` section
keeps for its largest replaced ranges (`code.blame_range`, above), and never an added line.
It is file-level: a blamed line in another function of the file counts too. A renamed file's
lines are blamed under its old path and match nothing. A function is a `hub` when its name's
busiest definition is called from at least `LOOM_CODE_SYMBOL_USES_HUB_FAN_IN` sites outside
tests. That count is the weekly fan-in statistics' `fan_in_name`, which a symbols row
carries when it exceeds the row's `fan_in_nontest`; the definition may be in another file,
but one under the row's file and name must have a call site, and with the statistics off no
row is a hub. A hub's record holds fixes made for its callers, so its history is read after
the other functions': a hub past the section's cap of touched functions is not read, its
issues included, and is counted in `not_read`. A hub row that traces no issue and shares no
blamed line comes last. The other rows keep their order by the counts that make
`regressions`.

The answer comes first: `verdict` and `verdict_causes`, read off every section the brief
holds, whatever the tier serves, and off `rationale` when this read serves it. A verdict
other than `gaps` or `unsettled` says that every check it rests on ran in full. The
values are tried in this order:

- `gaps`: something to act on; `verdict_causes` names each: `uncovered_symbol` (the
  coverage claim of a touched definition or setting says `uncovered`),
  `symbol_with_regressions` (a fix PR that names a touched definition, a revert that
  touched it, or an issue traced back to a PR that touched it; without the tracker record,
  a revert that touched its file counts),
  `randomized_setting` (CI randomizes a touched setting), `rationale_check`. After the
  gaps come the causes of what the brief did not read in full, as `unsettled` names them
  below (`symbols:not_read:46`), and the causes of `tests` (`tests:cooccurrence_only:<n>`
  too), `history` and `settings`: a gap found in what was read says nothing of the rest.
- `unsettled`, when what the brief is of was not read in full, the paths causes first,
  then the symbols causes led by `symbols:not_read:<n>`:
  - `paths:no_paths`, `paths:diff_unread`, `paths:diff_empty` (git read the diff and it
    holds no line of the changed files, so impact is sent none of them), `paths:diff_cut`
    (a source path with hunks past the 200,000 characters of the diff impact reads),
    `paths:not_read:<n>` (source paths past the 50 files impact reads);
  - `symbols:<verdict>` when the impact read could not answer (`unknown`, `not_covered`,
    `no_match`; `symbols:code.impact:<error>` when it raised), and `symbols:<op>:<error>`
    for another read the section rests on that raised (`file_rows_for_paths`,
    `functions_for_paths`, `caller_counts`, `fan_in`, `git_diff`, `git_diff_since`,
    `git_ls_tree`, `git_head:unread`, and `detect_lang` for a file read by its text whose
    language rule's parse could not run);
  - `symbols:unmapped_changes` for a changed source line in no function and placed on no
    definition that the brief does not exempt (below), and `symbols:new_side_unread` for
    a changed source file whose new side impact did not read to place the lines the diff
    adds (below), with `symbols:code.impact:new_side_failed` when that read failed and a
    later read may succeed, and `symbols:code.impact:placement_pending` when impact did not
    place a line because rows of a file the request reads may not be the running parser's
    (below);
  - `symbols:drifted:<n>` for changed source files that differ between the diff's old side
    and the commit the index rows are at, and whose lines are not placed there (below);
  - `symbols:ungraphed:<n>` for changed files the index holds no file row of, of a path
    the ingest reads for its symbols and does not refuse;
  - `symbols:index_error:<n>` for changed source files, or files in no language, whose
    file row records an index error (a file over the size cap, a failed chunking or
    parse), whose symbol rows are an older commit's or none;
  - `symbols:not_read:<n>` for touched definitions the section did not read, named in its
    `not_read` unless impact's list left them out (below);
  - `overlay:<reason>` for an open PR whose overlay was off (`no_repo_entry`,
    `head_not_in_mirror`, `no_merge_base`, `no_git_mirror`, `no_git_history`, `error`) and
    `overlay:partial` for one that did not read every changed file (its parse time was
    spent, or a parse could not run here), whose parse of a file raised or ran past its
    limits, that left unparsed a changed source file over `LOOM_CODE_INGEST_MAX_FILE_BYTES`
    whose added lines the brief would place, or that parsed another head than the one the
    brief's diff is read at (a push between the two reads, `head moved` in `overlay_note`);
  - `brief:v<n>` for a brief stored at an older payload version, built by rules that
    have changed since, when the read cannot rebuild it (see below).
- `no_source_change`: every changed path is a test, a document, configuration, a file
  the ingest reads no symbols of (an image, a file its denylist refuses) or outside the
  index; a file a lane parser reads for its symbols (C++, Python, shell, TypeScript, Go,
  CMake, a Kubernetes manifest and the rest) is source.
- `unsettled`, when a check did not run in full, did not decide or rests on a co-change
  alone: a read that raised (`tests:coverage_claim:TimeoutError`, named in the section's
  `failed` too), a cap or a request an op refuses (`tests:not_claimed:<n>`,
  `history:not_read:<n>`, `settings:not_read:<n>`), a row that did not decide
  (`history:unknown:<n>`, `settings:unknown:<n>`), a bound tracker `code.symbol_history`
  could not read (`history:tracker_unavailable:<n>`), a read `code.setting_facts` failed
  open (`settings:control_unread:<n>`, `settings:declaration_unread:<n>`,
  `settings:history_unread:<n>`, `settings:randomizer_unread:<n>`), `rationale:unknown`,
  `rationale:not_requested`, a section verdict such as `tests:partly_covered`, or
  `tests:cooccurrence_only:<n>` for claims whose strongest evidence is a test file that
  changed in a PR with the source (`pr_cooccurrence`): the claim says `covered_by`, but a
  co-change does not show that the test runs the changed code.
- `nothing_to_check`: each source line the PR changes is in no function and one the
  brief exempts (below): a blank line or a C++ `//`, prose or doxygen comment line
  (`symbols:no_seeds_in_hunks`); a PR with no claim for any other reason (a change only
  in a language the call graph is not built for: `symbols:no_indexed_paths`) is
  `unsettled`.
- `covered_no_gaps`: every claim says `covered_by`, the regression record is clean or
  file-level, every setting is known and the rationale `clear` or `none`; each claim
  rests on a coverage run or a test that names or includes its subject.
- `""`: no brief was found (`source` is `missing`).

`complete` is true when a brief was served whole and the response has no `degraded`. A brief
is whole when its build would store it, whichever sections a read serves. So these are not
complete: a brief one of whose reads failed or fell back, or whose diff was not read (for an
open PR, also one that came back empty with changed files); an open PR's brief whose overlay
was off or that a later read may complete (a changed file not reached, another head parsed);
a missing brief; and a stale brief served in place of a rebuild, whether or not the rebuild
ran. A limit every build meets again leaves it true, as a cap or a token cut does: an
overlay file whose parse raised, ran past its limits or is over the ingest cap, or a blame
read past its time limit (the blame and its window graph, a candidate's change diff, the
search for its merge commit); a timed-out blame is `blame_timed_out` among the blame
section's causes. A cap names what it left out in its section's causes, and a token cut
marks the section `truncated`. A stored brief is served as the build that stored it judged
it, so one an earlier build stored over a failed git read it did not list can answer
complete. The request ledger row records `out_complete` as `'true'` or `'false'`; a row an
older build wrote has none.

The brief caps its fan-out: coverage claims for the first six touched definitions and four
settings, regression records for the first six touched definitions (a name in two files is
two; hubs last, as above), facts for the first eight settings, and 50 touched definitions in
the symbols section's rows. The rows are picked from every touched definition
`code.impact` lists, one definition per changed file before a second from any, each file's
most-called first. The claims and records take the rows in that order. The settings caps
take the settings in the diff's order.

The symbols section names each touched definition it did not read in `not_read`, by file
(`{path, definitions_left_out, definitions: [[qualified_name, start_line], ...]}`), and
`symbols:not_read:<n>` counts every one, those `code.impact`'s list left out (its
`touched_source_left_out`) included, which have no names to store. The brief stores the
list beside its sections and serves it in the symbols section. A request `token_budget`
drops each file's `definitions` and keeps its count, then trims rows from the end, adding
each to its file's count, so every changed file stays named until the budget drops the
counts, last first. The wiring the PR adds that the section folds is counted in `collapsed`,
by kind: a file whose touched definitions are all such wiring is named in neither the rows
nor `not_read`. Each cap that leaves a subject out is a cause of its section, so the verdict
is never settled; so is a subject an op refuses to read, such as a compiler-tier name past a
field's 300 characters, since every build refuses it the same way.

The paths section stores its first 200 changed paths as rows; its `rows_total`, verdict and
causes count every changed path. The `rationale` section is never stored, so a read that
does not serve it (the trivial tier, or `sections` without it) answers `gaps`, `unsettled`
with `rationale:not_requested`, or `no_source_change`: `covered_no_gaps` needs
`rationale` in `sections` (or `sections` empty) on the standard or full tier. A brief one
of whose reads raised is served and not stored, and the next read builds it again (the
test home and the tests to run first are advice: a read of one that raised or was refused
decides no verdict, though one that raised still keeps the brief unstored); so is an open
PR's brief built without its diff, or from an overlay that was off (`overlay:error` when
git could not read its diff), left a changed file unreached when its parse time was spent
or its parse could not run here, or parsed another head. A parse of a file that raised or
ran past its limits does the same on every build of that file, at an open PR's head and
at a merged PR's parent alike, so that brief is stored, `unsettled`: `code.impact` names
`new_side_unread` for the file, and an open PR's `overlay_note` counts it. A changed
source file over `LOOM_CODE_INGEST_MAX_FILE_BYTES` whose added lines a brief would place
is left unparsed and counted in `overlay_note`, and the brief stays `unsettled` with
`new_side_unread`. Another file over that cap, one whose added lines no brief would place
(a file in a language the call graph is not built for, a test, or one the PR only deletes
lines from), adds no note, and its functions and the call sites it adds are not in the
overlay. `pr_files` takes a file over the cap within the request body's
`LOOM_MAX_REQUEST_BYTES`. A brief whose diff git read empty, as for a merge whose changes
were on its branch already, is stored and answers `unsettled` with `paths:diff_empty`. A
build that replaces an out-of-date brief is tried again unless it found nothing and noted
nothing, as described below.

A change to what a brief stores or how its verdict reads it raises the payload version (`v`
in the payload). A stored brief of the current version is served as it was built, and an
open PR's brief is built again only at a new head or payload version. A read of a brief of
an older version builds it again, a merged PR's from its own merge commit and an open PR's
at the same head, and stores the new brief in its place (`source` names the build); a read
after that serves it as stored. The old brief is served instead, its verdict `gaps` or
`unsettled`, with `brief:v<n>` among its causes, and `degraded` names
`code.review_brief: stale_brief_served` with the reason. That happens when:

- the read does not store (`store: false`, a measurement consumer, a posted diff);
- the host has no mirror of the repository, its mirror does not hold the merge commit
  or git cannot read it; a later read builds the brief once a mirror holds the merge;
- placement is pending (`placement pending`): `code.impact` may not place a line of the
  files the stored brief lists, as their rows may not be the running parser's (below), or
  the namespace has not converged and the brief lists none or may list only part of its
  paths; the read builds nothing and marks nothing, and a later read builds the brief once
  placement runs on them. A listed file the PR deletes waits for the heal too. A build that
  finds another file held back is not stored and marks nothing either, and that server
  process serves that brief without building it for five minutes;
- an open PR's brief is found by its number on a merged read;
- the build raised, noted a failed read (a tracker read past its budget, a diff git could
  not read, a mirror that has not fetched the indexed head yet, an `OVERLOADED` refusal,
  an open PR's head with no merge base), or came back unstored for a cause other than
  placement pending. The read marks nothing, that server process serves that brief
  without building it for 30 seconds, and a read after that builds it again.
  `degraded` lists `stale_brief_served (rebuild failed)`, then the build's notes, or
  `code.review_brief: brief_unstored` when it noted none. A server process holds a bounded
  number of such briefs; past that, the least recently read one is built again on its next
  read;
- another read in that server process is building the brief; `degraded` lists
  `stale_brief_served (rebuild running)`;
- a merged PR's build found nothing and noted nothing (a merge commit whose subject names
  another PR included); an open PR's build that finds nothing has noted why. `degraded`
  lists `stale_brief_served (rebuild failed)` and `code.review_brief: brief_missing`, and
  the stored row records the version that tried (`found_nothing_for`). A later read by a
  build that has this rule, of the same or a lower version, serves it without a build, noted
  the same way: the cost stays at one build per stored row and version, and the old brief
  answers until a build of a higher version tries again. Only a row whose marker could not
  be written is built again by the next read.

A brief stored at a newer version than the serving build's, during a rolling upgrade,
is served as it is.

`code.impact` maps a diff on its old side onto the index rows, which are at the indexed head
(at the merge commit when the ingest builds a merged PR's brief, before it moves the head).
A merged PR's brief sends it the diff reversed, whose old side is the merge commit, so its
lines fall on the functions the PR changed or added there; an open PR's brief sends the diff
as written, whose old side is its base. A changed source file that differs between that old
side and the commit the rows are at has its line numbers on other code there. A read of
`git diff --name-only` on the mirror finds those files, and a failed read keeps the brief
unstored. For a merged PR, such a file in a language the call graph is built for has its
diff lines placed at the rows' commit, where they land on the definitions holding them
there. One `git diff -U0` of the file between the merge commit and that commit reads its
change, and a failed read keeps the brief unstored. Its lines are placed only when that
change rewrote no line of the diff's hunks (context lines included) and inserted none
between two of them; for lines the PR removed, the lines on either side of where they were.
At most 50 such files of a brief are read, and a file is not placed when either commit holds
no file at its path, its change has more than 10,000 hunks, or the diff quotes its path (a
name holding a quote, a backslash or a control character). Such a file whose lines are not
placed, and every such file of an open PR, is `drifted`: the brief reads it as unread and
places no line. A diff the caller sends (`pr_diff`) may name a base the mirror does not
hold, so its drift is read off the blobs it names: a file is drifted when the old blob its
`index` line names is not the file at the path its lines are placed on (its new path; its
old one for a file the diff deletes) at the commit the rows are at (one `git ls-tree`). A
file that arrives at its path (one the diff adds, or a rename's or a copy's new path) is
drifted only when that commit holds another file there; with none, no row holds its lines. A
file git names with no `index` line and no hunk (a rename, a copy or a mode change that
changes no line) has no line to place, nor does a post-image sent with no diff. A file with
hunks and no `index` line, as in a diff not made by git, is drifted, as is a file two
sections of the diff change (a series of patches). A function the PR changes in a test file
is not listed: it is no coverage obligation.

A host without the repository's mirror starts no git for a brief it builds from the ledger
or from a posted post-image, and no clone. `degraded` names each read it did not make with
the reason (`git_mirror: diff_unread`, `git_mirror: drift_unread`), the symbols section
names it as a cause (`git_diff:no_git_mirror`, `git_ls_tree:no_git_mirror` for a posted
diff; `no_git_history` on a host with `LOOM_GIT_HISTORY=none`), and the brief is served
unstored.

A source file is one a lane parser reads for its symbols, by the language its file row
records; the ingest reads that language off the text, so a Kubernetes manifest, a Helm
template and an extensionless script are source. A file the diff adds or deletes whole
and the rows do not hold (one an open PR adds, one a merged PR deletes) is read by its
text in the diff, off the request's event loop: an extensionless file in a script
directory is shell when bash parses it, and when that parse could not run here the file
is unread and the read failed, so the brief is not stored. The ingest records such a
file as shell with its parse failed, not as a file in no language. A changed file the
index holds no row of is read by its path and the repository's denylist: the ingest
refused it, or reads no symbols of it, unless a lane parser reads a file of that path.

Impact places each changed line on its own side of the diff. A line the diff removes is
in the innermost function of the index rows at the old side that spans it. A line it
adds is in a function only where the diff's new side holds one that spans it: an open
PR's head, from its overlay's parse, where a function the PR adds holds its own lines;
or the parent of a merged PR, whose reversed diff adds the lines the PR removed, parsed
from the mirror as the ingest parses it, one file at a time on the overlay's parse pool
and none started after `LOOM_CODE_PR_OVERLAY_PARSE_WINDOW_S`. A function of the new side
is matched to the index's parser-tier rows of the file by the name the same parser gives
it, so a function the compiler tier names otherwise (a C++ function in an anonymous
namespace) is found under either name. A name the file holds as often on both sides
pairs in line order. A name held a different number of times (an overload added or
deleted), or one the index does not hold in the file (code a merged PR deleted), pairs
none of its functions, and their lines are in no function. A Python definition starts at
its `def` or `class`, and the decorators the diff adds or removes directly above it are
its lines too. A changed source file whose new side impact did not read is
`new_side_unread`: the overlay did not parse it, the file is absent at the parent or
past the ingest's size cap, or its parse raised or ran past its limits, as every build
of it leaves it. A read that failed and a later read may make (a git call that raised, a
mirror not ready, a parse that did not run in the window or could not run here: no
answer within its wall bound, a process killed twice or ended by a signal sent from
outside, one that did not start or failed outside its parse, tree-sitter or a grammar
loaded from outside the interpreter's site-packages) is `new_side_failed` too, a
failed read, so the brief is served and not stored. Every line the diff adds there is in
no function, and so is each line of a hunk sent with its header alone that replaces
lines. In a language the call graph is not built for (TypeScript, Go, CMake), every
changed line is a line in no function, and so is every line of a source file an open PR
deletes, which is `unmapped_changes` unless it is blank, a comment included.

A changed source line in no function, outside every function or in a class body, is
`unmapped_changes` unless it is placed on a definition (below) or it is blank (spaces,
tabs, vertical tabs, form feeds and carriage returns) or one of these C++ comment lines,
none ending with `\` or `??/` (which continues it onto the next line) or holding a
carriage return (where a compiler starts a new line): a line comment, or a line inside a
block comment that reads `* ` (one space) and a doxygen command, or `* ` and two words
or more of prose. In a prose line, punctuation after the first word, or a word (as the
lexer splits it at `-` or `'`) spelled as a macro (two characters or more, all capitals,
or holding `_`) or as an operator, a qualifier or a declarator keyword, makes it a
continued expression or declarator. In either kind, an end with `;` or `,` does too, and
so does a `\u`, `\U`, `\u{` or `\N{` escape where a doxygen command would be. A line
holding `/*` or `*/` is a change, a whole `/* */` comment included: inside a block
comment the diff leaves as it was, a `*/` ends that comment and turns the code below it
on or off, and the hunk need not show where the comment opened. A Python `#` line is a
change, since it may sit inside a module's string, and so is a blank Python line on the
first two lines or a blank shell line on the first, where it moves the lines an
interpreter line and an encoding cookie are read on. In C++, Python and shell, a blank
line or a comment below a line that ends with `\` (or `??/`, which the rule reads as one
in each of them) ends that line's macro or statement, so it is a change, and so is a
comment that starts a run the hunk shows no line above (a diff with no context), or
follows only blank lines of such a run, except at the top of the file, since it may sit
below such a line. A blank line there is exempt, so the comment below it is what keeps
such a change visible. A brace, a namespace line, an access specifier and an `#include`
are code: each can move unchanged code into another scope or change which overload it
calls. A comment in another language is a change, since the compiler reads some (a Go
build constraint, a cgo preamble, a TypeScript reference). A registration above a
changed signature is in no function at the side that holds it. The rule reads the
changed lines and the line above each run alone, so a blank line inside a multi-line
string or a heredoc, a comment-like line inside a C++ raw string or a macro argument, or
a declarator line whose macro is not spelled in capitals or with `_` (`* buf unused`,
`* NonNull ptr`), reads as blank or as a comment.

A changed line outside every function is placed on a definition, and adds no
`unmapped_changes`, where the language says which definition it belongs to. That
definition is then a touched symbol: it seeds the radius, and the tests section claims
its coverage, so the brief settles only when that claim says `covered_by`, and an
uncovered one answers `gaps`.

- A line of a class body is placed on the class, on the side that holds it: a line the
  diff removes on the index's class, a line it adds that no function of the new side
  holds on the class that holds the run's lines and the line on each side of it in the
  index; in Python a run below a class that ends at the line above it or in the lines
  the run replaces is placed on no class, since no line closes a Python class and the
  run may continue the one above it. In C++ that is a member line, one declaration whole
  on one line (a second after a `;` or a `,` outside brackets, as in
  `int x = 0; void f(int y = 1);`, keeps it a change): a member, a static constant, a
  method prototype or a constructor, ending with `;`, with every bracket it opens closed
  on the line and none closed it did not open. Any other line stays a change: a brace, a
  class head or its base clause, an access specifier, a `using` declaration, a `friend`
  declaration without a body (a friend defined in the class body is a function of its
  own, below), a namespace or preprocessor line, a line of a prototype or a template
  head spread over lines (the head they continue may be `virtual`), a macro call, a
  statement (`return x;`), a line holding `virtual`, `override` or `final` (they change
  which function a call through a base reaches, an override no claim on the class
  covers), a line that holds one of those words after a member, `/*`, `*/`, a raw
  string's opener or a quote no literal closes, and a line below one that does not end a
  declaration or a scope's head (a `virtual` or a `template <...>` alone on the line
  above). The words are read as the line spells them: an override declared without
  `override` reads as a member, and a claim on the class then decides it. In Python an
  attribute (`retries = 3`, `name: str`) of a class body outside its methods is placed
  when it leaves no bracket open and the line above it is code that leaves none open
  either, and a string line (a docstring) when it sits right below the class's head,
  whole on its line. Any other line stays a change: a `class` or `def` head, a
  decorator, a compound statement's head, a `return` line, a line with an odd count of
  `"""` or `'''` (it opens or closes a string around lines the diff leaves), a
  decorator's argument, which belongs to the method below it, a string line below any
  other line (an argument's or a value's, below a dict key's `:` too), a line below a
  blank or comment line, where the brackets open above are not known, and a line below
  one that leaves a quote open (the last line of a string spread over lines), whose code
  is not known either.
- A C++ prototype is placed also on the function it declares, when it is a member line
  by the rules above and the diff's files outside tests hold definitions of one
  qualified name for it: in a class body the function whose qualified name is the
  class's and the prototype's; at file scope a free function of its name in the same
  file or a file of the same stem in its directory (`widget.h` and `widget.cpp`), or a
  registration function by the index's registration rule (`registerWidgets`), which is
  often declared beside the call that runs it. Of those it is placed on the definitions
  whose parameter types are the prototype's, names and defaults aside, or those of a
  prototype of its name that its run replaces one for one (the run removes as many
  prototypes of the name as it adds; one that keeps `f(int)` and declares `f(long);`
  beside it replaces none): the index holds the old side's definitions, so a changed
  signature (`resize(int w, int h);` replacing `resize(int w);`) declares the
  `resize(int)` the index holds. A prototype whose types match no definition there
  declares another overload, whose claim says nothing of it, and stays a change; so does
  one whose parameter the two sides spell differently (`unsigned` and `unsigned int`). A
  compiler-tier row names its overload by a hash, so its types are read off the parser
  tier's row of the same definition. A free function is one at global scope or in a
  scope the index shows to be a namespace: a scope that holds a class or struct row and
  neither is one nor sits in one (a class whose own row sits outside the diff's files,
  with a nested class's row in them, reads as one). A function in a scope the diff's
  files show nothing about may be a method of a class declared elsewhere, so a
  file-scope prototype is not placed on it, nor on a free function of its name when
  those files also define a function of the name not known to be free, a method of a
  class the index holds included (the line may sit in the body of a class whose head the
  parser does not read, and so has no row, declaring that method), and one the compiler
  tier names in an anonymous namespace is not placed either. A prototype whose function
  the diff's files do not define stays a change, in a class body too: its defaults and
  parameters reach the function's callers, which a claim on the class does not decide.
  So does a prototype in a class body when a function of its name sits in a scope nested
  in the class, which it may declare instead, and a class-body line that names something
  before a `(` but is not read as a prototype (a default argument written with braces).
  A trailing `//` comment is not read, unless it holds a `#`, `/*`, `*/` or an odd count
  of `"`, which keep the line a change. The namespace a file-scope prototype sits in is
  not read either: a free function of its name in another namespace of the same-stem
  file is its candidate as well. Definitions under two qualified names leave it a
  change, and so does a file-scope line whose parentheses start with a literal
  (`static const std::regex re("a+");`), a constant built by a constructor. A
  registration statement inside a registration function's body is that function's line
  already.
- The rules read the changed line, the line above it and the index's rows, and they are
  as good as those rows. A line of a method the parser did not read as one (a head
  spelled with a macro it cannot expand) sits in the class body by the rows, so a
  declaration in its body (`size_t n = rows.size();`) reads as a member line and is
  placed on the class that holds the method: a claim on the class then decides it. The
  parser holds a row of each named class or struct, a nested one and one defined in a
  variable declaration or a `typedef` included, and of each method under `#if`, `#elif`
  and `#else`; a friend defined in a class body is a function of the namespace around
  the class, so its body lines are its own (two friends of one namespace with the same
  parameter text, a `swap(Self & a, Self & b)` in two classes, share one row as two
  overloads of one signature would, and the body of the one whose row is lost reads as
  its class's); a union is a struct row, and an unnamed class, struct or union
  (`struct { int a; } pair;`) has none, so its body reads as the scope around it, a
  statement in an inline method of it too. A C++ `struct` is no definition the brief
  claims, and `code.impact` reads its rows for placement alone: a line of the body of a
  struct the index holds a row of stays a change. Since only the changed line and the
  one above it are read, a line inside a string or a macro call that spans lines with no
  `\` (a raw string's body, a call's arguments) reads as what its own text declares when
  the line above ends a declaration, and is placed as one: the hunk's lines are not read
  for the string or the call around it. For the same reason a `virtual` alone on a line,
  with a comment or a blank line between it and the prototype it starts, is not seen,
  and the prototype is placed as one of the class; and in Python a method the parser
  gives no row (one defined in a class body's `for`, `while` or `match` block) sits in
  the class body by the rows, so a line of its body shaped as an attribute is placed on
  the class. The rules are as good as the rows of the running parser: while the ingest
  re-extracts after a parser change, `code.impact` places no line of a file the
  re-extraction has not healed yet (the namespace's recorded `symbol` stage stamp is not the
  running one, or the state cannot be read, or the state records a re-extraction of the
  symbol stage under way; the state is read at most five minutes late). The re-extraction
  heals, in sorted path order, the files of the language families whose extractor moved, and
  records the last path it healed, so a file up to that path, or of a family it does not
  heal, is placed as soon as the state says so, while the rest of the namespace is still
  re-extracted. Once that walk reaches its last path, every file is placed while a second
  walk re-resolves the files' calls, although the recorded stage stamps move only when that
  walk completes. While any file the request reads is held, whether the diff changes it,
  deletes it (the file is at the index's head until the deletion merges) or the request only
  reads it, no prototype is placed: a held file may lack a row the running parser writes (a
  nested type's method of the prototype's name) or hold one that makes the name ambiguous. A
  member line that declares no function is still placed on its class. A file a commit
  changed during the heal is extracted by the running parser too, and is still held until
  the heal passes it. With a file the request reads held, a line placed on nothing names
  `placement_pending` beside `unmapped_changes`, and a review brief built then is served and
  not stored, so a read after the heal builds it again; a brief of an older payload version
  is not rebuilt then (`placement pending`, above). A file whose heal failed keeps its rows,
  as it does once the namespace converges. An older build serving beside this one during an
  upgrade is a known gap: the rows it writes before it records a re-extraction, those of the
  commits it ingests, and those of a heal it starts again onto its own stamp over files this
  build's progress already records as healed, are its parser's under this build's stamp, so
  in those files a line of a nested type's body may be placed on the class around it until
  the file is extracted again. With `code_extractor_rechunk_enabled` off no re-extraction
  runs: a namespace places the lines of a file only while its recorded symbol stage stamp is
  the running one, or a re-extraction onto the running stamps recorded before the switch
  healed the file or leaves its family alone (a bootstrap or a full `loom code backfill`
  writes the stage stamps when the namespace records no extractor stamp), and names no
  `placement_pending`.
- No line is placed that a macro or a statement continues (the line above it ends with
  `\` or `??/`), that starts a run the hunk shows no line above (a diff with no context),
  or that sits in a function the new side pairs with no row, or on a side nobody read.

A constant or a static at file scope stays a change: the index links no C++ variable to
its readers, and a Python `reads` edge records an attribute read (`config.LIMIT`, a
typed receiver's field) but not a bare name read in its module or after `from config
import LIMIT`, so the readers it holds are not all of them and no claim on them could
decide the line. So do an `#include`, a `using` line, a namespace line and a brace.
Shell scripts have no class and no prototype, and the other languages' lines in no
function stay changes as before. A data member or a static constant of a class is placed
on the class like its other members: the brief claims the definition a change sits in,
as for a function whose body changes, not the code that reads it, and a constant at file
scope sits in no definition.

The symbols section lists the wiring the PR adds as counts in `collapsed`, not as rows.
The fold is how the section shows them: their coverage claims and regression records
are read all the same. The kinds follow the index's
own name rules: `registration` (C++'s registry convention: `REGISTER_FUNCTION`,
`registerStorageMergeTree`), `factory` (`create`), `constructor` (`A::A`, `__init__`)
and `one_line` (a definition the parser holds as one line, such as a trivial override).
A touched function is collapsed only when its whole parser extent is lines the diff adds
in a block that deletes none, so wiring the PR changes keeps its row, and its call sites
were counted for it alone (one definition of its name in the file). A function only the
compiler tier holds (a file the parser does not read, a function a macro expands to)
has no parser extent, so it keeps its row. Call sites are counted in both tiers,
under each tier's id of the definition, and a site both record counts once. Then a
registration function of at most eight lines is collapsed when it has at most one call
site and that one is a registration (a registry method such as `registerFunction` is
called by every registration; a `registerStorageFoo` whose creator lambda checks the
engine's arguments keeps its row). A one-line definition, a
factory or a constructor is collapsed only as a member of a class the PR adds in the same
file (one the PR inserts into an existing class changes that class, so it keeps its
row): a one-line definition when no call site is outside a registration; a factory or a
constructor of at most eight lines when no call site is outside a registration or, with
at most eight sites, outside the methods of its own class (the
`std::make_shared<FunctionX>` in `FunctionX::create`). An open PR's diff is
its head's, which the index rows are not at, so its brief collapses nothing. The
section's `note` gives both counts.

The first `tests` row, `kind: "run_first"`, names the tests to run first: the first five
tests `code.test_gate` lists for the PR's diff that say `must_run`, in its order, the
strongest evidence first. A lead is listed only inside such a test, as a file its run
command runs too. Files that share a run command are one test, and a file with no run
command joins the first test that holds a file of its directory and name up to the first dot
(a case's expected output beside its script; a dotfile's whole name); files with different
run commands are never one test. A test of several files names its first five in
`test_paths` and counts them in `test_paths_total`. Each test carries its run command
(`run`, with `run_unknown: true` when the gate knows none) and the gate's `why` and
`evidence` for its first file. The brief reads the gate's first 200 rows.
`must_run_left_out` counts the `must_run` files the gate holds under none of the five, and
`others_left_out` the gate's other test files under none of them, every one that does not
say `must_run` (its leads, and the stem partners that are not named after an edited module),
which `code.test_gate` lists or counts. `note` says both, and says plainly when no test is
tied to the change itself. A file past those 200 rows and a lead the gate cut are counted
whatever their run command, and the gate's count of cut leads is a lower bound. The row says
`cut: true` when the gate did not read the whole change, or read a changed source file on
another revision: a changed file is missing from the gate's `changed_files` (the files it
read), the diff is longer than 200,000 characters, the gate's causes say `truncated` (its
call-graph walk or coverage read was cut), or a changed source file is drifted (the index
holds it at another revision than the diff's old side and its lines were not placed there,
so they may map onto other definitions) or a drift read failed, or the brief was built with
no diff (from its changed paths alone), when its list may name a file the PR deletes. Its
list and counts are then of what it read. The gate reads test links at the revision the
index holds, as the claim rows do, so the brief of a merged PR built after the index moved
past it can name a test added since. A test file the PR deletes or renames away is no test
to run: with the diff, its row among those the brief reads is neither listed nor counted.
The row is advice no verdict rests on: a read of the gate that raised keeps the brief
unstored, and a refused read, or a gate that lists and counts no test, leaves the row out. A
brief whose diff git read empty has no row: the gate would list the tests of every function
of the files it was sent. A gate that names no `must_run` test, or only deleted ones, but
counts other tests or the leads it cut gives a row with no tests, their count in
`others_left_out` and a `note` that no test is tied to the change itself, or, when it counts
`must_run` files past the rows the brief reads, how many are left out with none listed. A
brief stored with no `run_first` row says nothing of the tests to run first:
`code.test_gate` lists them.

Each `tests` row of a symbol or setting carries the coverage claim's `verdict`, its
`strongest_tier` (`code.coverage_claim`'s evidence tiers), up to two `tests` of that tier
by repository path, and `tests_at_tier`, how many tests of that tier the claim listed (it
lists at most five). The weaker tiers' tests are left out: a short name's grep can reach
thousands of files.

At the `standard` and `full` tiers the brief also has a `rationale` section: the design
decisions and constraints (rows typed `decision`, or tagged `decision` or `constraint`,
active or conflicted as the pre-edit block shows them) in the repository's trunk code
namespace whose `files` or code links touch the PR's files. It is read on every call, from
the trunk namespace only when the caller may read it, and never stored with the brief, so
a decision recorded or changed after the merge shows up on the next read. It reads the
first `LOOM_CODE_REVIEW_BRIEF_RATIONALE_PATHS` (10) changed files, source files first, of
those the brief stores, and keeps at most `LOOM_CODE_REVIEW_BRIEF_RATIONALE_ROWS` (8)
rows, those with something to check first. It serves whole rows, `check` rows first and
then constraints. `LOOM_CODE_REVIEW_BRIEF_RATIONALE_TOKENS` defaults to `0` (unlimited);
a positive setting or request token budget trims whole rows to fit. Each row
carries the pre-edit block's line for it with its value cut at the line length (source,
`(pinned)` and the code-change note kept), `pinned`, `code_state` and a `verdict`. The
line shows a code state that is not `fresh`; `code_state` holds the state of every row.
When a served row has a code state, `fresh` too, the section's `note` says what it was
compared with: the repository as Loom indexed it, not the caller's checkout. Each
changed file read is one `memory.for_file` read: four ClickHouse reads (files match, code
links, their memories, the linked rows; a file with many links slices the last), each
keeping up to 50 rows with up to `LOOM_MEMORY_FOR_FILE_WHOLE_TOKENS` × 48 bytes of value.

The check looks for two kinds of name: the code-shaped names in a row's `Rejected:`
clause, up to a `Realized:` one (backticked, qualified like `A::b`, or calls like `f()`),
and the snake_case names anywhere in a constraint's value, backticked or not, bare or
qualified (`Setting::distinct_spill_ratio`). It is a whole-word match on the lines the
diff adds, read up to 200,000 characters of a posted diff or 200,000 bytes of the
mirror's, so `check` means "read this row against the diff", not a violation found.

| Row verdict | Meaning                                                                                                                                                                                                                |
| ----------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `check`     | the diff adds one of the row's checked names (`names`)                                                                                                                                                                 |
| `clear`     | the row has checked names and the diff adds none of them                                                                                                                                                               |
| `unknown`   | no name found, but the diff could not be read here (git failed, even part way), was cut, or has a hunk that miscounts its lines, or the row's value was cut (`diff_unread`, `diff_cut`, `diff_malformed`, `value_cut`) |
| `""`        | the row names nothing to check                                                                                                                                                                                         |

The section's verdict is `check` when any row says so, then `unknown`, then `clear`, and
`none` when no row has anything to check. It says `clear` or `none` only when every
changed path and every matching row was checked; otherwise it says `unknown`, and the
causes say what was left: no repository is configured for the namespace (`no_repo`), the
brief stores no changed path (`no_paths`), the caller may not read the trunk namespace
(`trunk_not_readable`), a stored changed-path list that may be cut (`paths_maybe_cut`: the
brief stores the first 50 changed files plus the files of the diff's hunks, up to 200, so
a list of 50 or more may hold fewer than the PR changed), changed paths of that list not
read (`paths_not_read`), a path whose read reached its 50 rows (`paths_at_row_ceiling`), a
path whose code-links read failed (`links_not_read`), or rows the row cap left out that
had something to check (`rows_not_read`).

`code.conventions` states the repository's recurring maintainer checks as facts over one
PR's diff (`pr_number`, `head_sha`, `files` or `diff`), never as opinions; `rules` narrows
which checks run. The diff it reads is capped at `LOOM_CODE_CONVENTIONS_DIFF_MAX_BYTES`.

#### Reading order

[`code.review_brief`](../../reference/operations/code.md#codereview_brief) with
`order: "reading"` (default `stored`) also serves the symbols section's rows in the order a
reviewer reads them: `sections.symbols.order` is `reading` and `sections.symbols.steps`
lists them. The steps cover the rows the token budget served, never a row it trimmed, and
are read on every call, never stored with the brief. The answer's `order` is `reading` when
the steps were served; a read that asked for none, or whose `sections` leave out
`symbols`, has no `order` field.

The order:

- Entry points first: a row no other served row calls, in file order (path, then first
  line).
- After each entry point, the rows it calls, depth first, each one's callees in file order.
  A row is read once, where it is first reached, so in a diamond (`a` calls `b` and `c`, `b`
  calls `c`) `c` follows `b`.
- Then each cycle that no row outside it calls, in file order: it starts at its first row
  in file order, an `entry` step, and is broken at the first row read again. A row such a
  cycle calls follows the cycle, wherever it is in file order. A function's call to
  itself is ignored.
- Then the PR's test files (its `paths` rows of class `test`), sorted by path.

The calls are the call edges among the rows' definitions in the index, both tiers. An open
PR's edges are the indexed head's: a call the PR adds is not an edge yet, and a function it
adds (`via: added`) has none, so such a function reads as an entry point.

Each step has `step` (from 1), `kind` (`symbol` or `test`), `path`, `qualified_name` and
`start_line` (`''` and `0` for a test file), `end_line` (`0` when its extent is not known),
`depth` (calls from its entry point), `role` (`entry`, `callee` or `test`), `called_by` (up
to three rows that call it, in file order), `decisions` and `conventions`. A file's
decisions and conventions are on the first step on that file; a later step on the same
file has both lists empty.

- `decisions`: up to three decisions and constraints on the step's file, from the read
  the `rationale` section makes (the same read, made once), with its rows the row cap left
  out included. Each has `memory_key`, `namespace` (the trunk code namespace), `kind`
  (`decision` or `constraint`), `line` (as the rationale row prints it, at most 300
  characters), `via: path` and `run_id` `''`. The read covers the changed files the
  `paths` section lists, source files first, up to `LOOM_CODE_REVIEW_BRIEF_RATIONALE_PATHS`
  of them: a step on any other file has none, and `reading_causes` counts such files.
- `conventions`: up to three evidence rows, as `{rule, verdict, line}`, that show where the
  PR breaks a convention (`violated`) on the step's file, and the lead that the PR's
  changelog category is rare (`unusual`) under the directory prefix the PR touches most,
  on each file under that prefix. Each rule's first row comes before any rule's second,
  and a violated rule's row before the lead's. A violated rule's evidence also lists what
  the PR got right, such as a history entry the diff adds or a widely called function a
  test names; those rows are left out. A row is on the PR's own file: a new test whose
  name an earlier PR's file holds is on the new test's step. `line` is the evidence's
  line number and text, or, where the evidence has neither, what the rule found: the
  file that holds a new test's name and the PR that added it, the `.reference` file a
  new test lacks, a file of a bug fix that adds no test, or the category's share of the
  prefix's merged PRs. The rows come from one `code.conventions` call per brief: by
  `pr_number` for a merged PR, by the posted files and diff, else by the open PR's head.
  The call runs the seven rules that can show a break (not `setting_docs` or
  `test_only_change`) and starts no mirror clone: on a host without the repository's
  mirror, the rules that need the diff answer `unknown`. A row on a file with no step, or
  past a step's three, is counted in `reading_causes`.

The steps add one read of the rows' files' functions, one read of the calls among their
ids (at most 2,000 caller and callee pairs over 500 ids) and the `code.conventions` call;
the rationale's memory read runs beside them. The read waits 1.5 seconds for the call. A
call past that runs on in the background. When the call noted no degradation, the same
server serves its answer to the next reads of the brief for ten minutes, or for one minute
when a rule answered `unknown`: the PR ledger, the mirror or the coverage control can
decide that rule later without a new index. After a call that noted a degradation, the
next read calls again. At most eight calls run at once on a server, those past every read's
cut included: a read that would start another serves its steps without conventions. A read
in call order is priced by the `reading` budget shape.

The symbols section's `tokens` and the answer's `tokens_used` count the steps, and a
positive `token_budget` covers them. The rows are those a read in the stored order serves
under the same budget, and the steps take what the sections leave of it: when they do not
fit, their decisions and conventions go first, last step first, then the last steps, so the
steps served are the first in reading order. A file's decisions and conventions are counted
once, on its first step.

`sections.symbols.reading_causes` names what the order did not read:

| Cause                      | Meaning                                                                                                                                                                                                                                                           |
| -------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `ids_unread`               | the definitions of the rows' files could not be read: every step is an entry point, in file order                                                                                                                                                                 |
| `edges_unread`             | the calls among them could not be read: the same                                                                                                                                                                                                                  |
| `edges_cut`                | more than 500 ids, or more than 2,000 pairs (the read keeps the first 2,000): a call past the cut is left out and its callee may read as an entry point                                                                                                           |
| `conventions_timed_out`    | the `code.conventions` call ran past 1.5 seconds: no step has conventions. The call runs on, and its answer serves the next read unless the call noted a degradation                                                                                              |
| `conventions_busy`         | eight `code.conventions` calls were running on the server, none of them this brief's: no step has conventions                                                                                                                                                     |
| `conventions_failed`       | the `code.conventions` call raised: no step has conventions                                                                                                                                                                                                       |
| `conventions_unknown:<n>`  | `n` of the seven rules answered `unknown`, as every rule does without the PR's files and diff (a merged PR the PR ledger does not hold, no git mirror on this host, a head the mirror lacks) or after a failed read: no step shows a break such a rule would show |
| `conventions_left_out:<n>` | `n` evidence rows that show a break on no step: on a file with no step (its change is in no function, such as a list of settings, or the token budget trimmed its rows), or past the three a step carries                                                         |
| `decisions_unread`         | the rationale read failed, the caller may not read the trunk code namespace, or no repository is configured for the namespace: no step has decisions                                                                                                              |
| `decisions_paths_left:<n>` | the rationale read did not read `n` files that have a step: past its path cap, or not among the `paths` rows the brief stores. Their steps have no decisions, whether or not one governs the file                                                                 |
| `not_ordered:<n>`          | `n` touched definitions the section names in `not_read` and not as rows, so not as steps                                                                                                                                                                          |
| `step_refs_cut:<n>`        | the token budget left no room for `n` of the steps' decisions and conventions, which went from the last steps first                                                                                                                                               |
| `steps_cut:<n>`            | the token budget left no room for the last `n` steps, even with no decisions or conventions                                                                                                                                                                       |

### Runs linked to a PR

A run is linked to a pull request when it names the pull request (`pr_number` on
[`run.progress`](../../reference/operations/run.md#runprogress) or `run.complete`), when
the PR history resolves one of its commits to it, or when the pull request's body names
it in a `Loom-Run:` trailer; `link_source` says which
([commits and pull requests](../runs.md#commits-and-pull-requests)). Two code reads list
those runs, each only the runs in namespaces you read: a run in any other namespace is
left out of the list and of every count.

- `code.history` lists up to five runs on each row, as the
  [history section](#history-of-a-symbol-a-path-or-a-line-range) says: what each run was,
  not what it found. The runs of a page come from one read of the links and one of the
  runs.
- `code.review_brief` lists in `runs` up to ten runs linked to the briefed pull request,
  merged or `open: true` alike: an open pull request's runs are linked by the number a run
  named or by its head commit. Each run adds `summary` (`done`, `dropped`),
  `requirements` (each `id`, `text` and `covered`: a check that names the requirement
  passed and no later check of that check's name failed), `checks` (one entry a check
  name: `name`, its newest result `latest`, `streak`, `failures`, `last_ran_at` and the
  requirement ids it named) and up to ten `decisions`, the newest recorded under the run.
- The brief's `rationale` section adds `run_rows`: those decisions as
  `{memory_key, namespace, kind, line, via: "run", run_id}`, `line` as
  `<scenario> -> <outcome>` (at most 300 characters), in the order of `runs` and each
  run's newest first. A key the section's served `rows` cite in the trunk code namespace,
  or an earlier run row in the same namespace, is left out, and the list stops at
  `LOOM_CODE_REVIEW_BRIEF_RATIONALE_ROWS`: a decision a `token_budget` trimmed from
  `rows` is cited here when one of the runs recorded it. A decision a run recorded names
  no file, so `rows`, which are read by the PR's files, never hold it: `run_rows` is how
  it reaches the brief. The section's `verdict`, and the brief's, read `rows` alone: no run row is
  checked against the diff. A tier or `sections` without `rationale` serves no
  `run_rows`, and the reading order's steps carry path rows only.
- Neither `runs` nor `run_rows` counts in `tokens_used`, and a `token_budget` cuts
  neither.
- The runs are read beside the rationale and the reading order, so a brief's read waits
  for no extra step. A read that finds no brief (`source: missing`) lists no runs.

A token narrowed below the namespace (`own_user`, `own_session`) gets `runs: []` on every
history row and brief, and no `run_rows`, with no read of the links: a run's goal and
decisions are not filtered by user. A namespace with no repository configured lists none
either. A failed read, and a read before the server has loaded the repository registry,
serves the rows and the brief without runs and names `runs_unread` in `degraded`; a
failed read of the checks or the decisions leaves that part out of each run and names
`code_runs: checks_unread` or `code_runs: decisions_unread`.

### Scoring the regression record against confirmed bugs

A client can measure whether a brief's `history` section predicts the bugs it confirmed:
label each confirmed bug, and each PR known not to have caused one, with `run.grade`, then
read each labelled PR's brief as it would have read at the merge.

1. **Label the PRs.** A PR is a confirmed bug when a later PR reverts it or fixes a bug it
   shipped, and a known non-introducer when a bug it was suspected of is proven to come
   from elsewhere. Keep the label runs in a namespace of their own, so that they stay off
   the Runs page and the run counts of a working namespace. For each such PR, open a run
   with `run.begin`: a `goal` such as `bug label for PR <number>`, an agent such as
   `bug-labels` and `metadata` `{"pr_number": <number>}`. Close it with `run.complete`,
   `status` `completed` and an empty `memories_used`: `run.grade` skips a run that is
   still active, and the empty list keeps the grade off every memory
   ([graded runs](../runs.md#graded-runs)). Then grade the `run_id` that `run.begin`
   returned, which differs from the one sent when another user holds it
   ([ids the server reserves](../runs.md#ids-the-server-reserves)): `fail` for a bug, with
   its reverting or fixing PRs as `ref`, or `pass` for a known non-introducer.
2. **Read the labels back.** `run.list(agent="bug-labels", grade="fail")` in the label
   namespace returns the bug labels, and `grade="pass"` the others, up to 200 a page. Page
   with `limit` and `offset` until the first page's `total` is reached. Each run's
   `metadata.pr_number` names its PR. A PR one run grades `fail` and another `pass` is a
   bug: cleared of one bug, it can still have shipped another.
3. **Read each PR's brief at its merge.** Call `code.review_brief` with the PR's number,
   `history_at_merge: true` and `sections: ["paths", "history"]`. The server builds the
   brief now and neither serves nor stores a stored one. Its `history` section reads each
   function's record as `code.symbol_history`'s `before` reads it, at the PR's merge time
   in the ledger, so the PR itself and every later fix are out of it, and the section
   names that bound in `before`. The other sections read the index as it is. A PR the
   ledger does not hold inside the indexed head is refused with `NOT_IN_LEDGER`; one that
   merged after the indexed head reads once the index reaches it. A PR that touches no
   function the index holds has a section with `status` `empty`, verdict `no_symbols` and
   a `before`: its record is empty, so it scores as not flagged. An answer with `source`
   `missing` is a build that failed: read the PR again.

   Leave out, and count by label and reason, a PR whose `paths` section has the cause
   `diff_empty`: git read its merge diff as empty, so the functions it touched are
   unknown, not absent. Leave out and count, too, a PR whose `history` section:

   - has no `before`: a server without `history_at_merge` read it up to its head;
   - has a `status` other than `served`, unless it is the empty `no_symbols` record;
   - lists `failed` reads: a record that failed may hold the flags.

   A `not_read` cause stays in: it is the brief's cap on the functions it reads, the same
   on every read.

4. **Score per PR.** The brief flags a PR when its `history` verdict is `regressions`,
   which a row with a named fix, a revert or a traced issue on record makes; that row's
   `regression_prs` are the evidence behind the verdict. Precision is the share of flagged
   PRs graded `fail`, recall the share of `fail` PRs the brief flags. Compare both with the
   base rate and with a flag on PR size alone (`rows_total` of the `paths` section, the
   changed-file count), since a larger PR is both more likely to break and more likely to
   touch a function with a record.

A PR merged soon after the ledger's first PR has a shorter record than one merged later.
`bench/regression_record_grade.py` runs steps 3 and 4 on a labels file or on the pages of
step 2 ([results page](../../benchmarks/results.md#regression-record-against-confirmed-bugs)).
Read `regression_prs` for what it lists: the earlier fixes, reverts and culprit PRs of a
function, and the tests they changed (`test_gate`), which say where to look and what to run.

## Why a line exists

`code.why` answers why lines of a file exist: the merged pull requests that last changed
them, the runs that made those changes, and the decisions linked to the file.

| Field        | Meaning                                                                                                                       |
| ------------ | ----------------------------------------------------------------------------------------------------------------------------- |
| `repo`       | the repository: owner/name, host/owner/name, a remote URL or a code namespace; `''` reads the code `namespace` the call names |
| `path`       | the file's path in the repository                                                                                             |
| `start_line` | the first line, 1-based                                                                                                       |
| `end_line`   | the last line, not below `start_line`; a range over 400 lines is cut to 400                                                   |
| `at_commit`  | the commit the line numbers were read at; `''` reads them at the indexed head                                                 |
| `limit_prs`  | at most this many pull requests, 1 to 5 (default 3)                                                                           |

The op blames the range over the PR history (`code.blame_range` with the blame order),
from the history's oldest merge to the indexed head, and names each merged pull request
that last changed one of its lines, most lines first. A pull request the ledger lists for
the file but that changed none of the lines is not named. Each pull request comes with
the runs linked to it (`runs`, by their `pr_number`), then the runs that pushed one of the
range's commits straight to the trunk (`pr_number` 0, `link_source: "direct"`): each run
with its goal, summary, requirements and their coverage, checks and its ten newest
decisions, at most five runs a pull request and twenty in all. `related_decisions` holds up
to five decisions and constraints of the repository's trunk code namespace linked to the
file, as `memory.for_file` lists them.

| `verdict`         | Meaning                                                                                                                     |
| ----------------- | --------------------------------------------------------------------------------------------------------------------------- |
| `found`           | a run you can read is linked to one of the pull requests or direct pushes                                                   |
| `no_readable_run` | no run you can read is linked: none exists, or none is one you can read, and the answer does not say which                  |
| `unknown`         | Loom could not tell which change wrote the lines, or could not read the runs linked to the pull requests; `causes` says why |

| Cause                                                                                        | Meaning                                                                                                                  |
| -------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------ |
| `repo_not_indexed`                                                                           | the repository is not in the code index, or you cannot read its code namespace                                           |
| `pr_history_off`                                                                             | `LOOM_CODE_PR_HISTORY_ENABLED` is off                                                                                    |
| `no_ledger`                                                                                  | PR history is on, but it holds no merged pull request yet                                                                |
| `path_not_at_head`                                                                           | the indexed head no longer holds the file `at_commit` named                                                              |
| `line_changed_since_at`                                                                      | the indexed head rewrote or removed lines of the range since `at_commit`; the answer is for the lines that replaced them |
| `window_unresolved`, `range_past_end`, `blame_timed_out`, `blame_failed`, `path_not_indexed` | the blame did not answer, as `code.blame_range` names it                                                                 |
| `ledger_failed`                                                                              | the PR ledger could not be read                                                                                          |
| `before_pr_history`                                                                          | every line that says something (blank, comment and brace lines left out) was last changed before the PR history begins   |
| `links_unread`                                                                               | the runs linked to the pull requests could not be read: the verdict is `unknown` and the pull requests stay              |
| `checks_unread`, `decisions_unread`, `decisions_cut`                                         | a part of the runs could not be read and is left out                                                                     |
| `related_decisions_unread`                                                                   | the decisions linked to the file could not be read; the verdict stands                                                   |

`pr_history_from` is the day of the PR history's oldest merge: the blame starts at its
parent, so a line last changed before it names no pull request. On a release-branch
namespace the history begins at the older of that branch's oldest backport and the trunk's
oldest merge, the trunk's only when you can read the trunk. When your grant on the trunk
cannot be read, the history begins at the branch's oldest backport and `degraded` names
`identity: why_trunk_unverified`. Loom keeps the start for ten minutes.

With `at_commit`, the lines are first placed at the indexed head, as `code.edit_context`
places names: `mapped` holds `from_commit`, `to_commit`, the file's `path` at the head and
the range's `start_line` and `end_line` there when the head moved them. The commit must be
one the indexed head contains, and must hold the file at `path`: otherwise the call is
refused (422), with `reason: outside_indexed_head` for a commit the indexed head does not
contain.

A repository whose code namespace you cannot read answers as one that is not indexed. A
linked run in a namespace you cannot read is left out and not counted, so the answer
equals the answer for a pull request no run is linked to. The surfaces then print "No run
you can read is linked. Runs are shared through a team namespace or a grant." A token
bounded to a user or a session is refused, since the runs carry no user to filter by.

From a terminal, `loom why src/billing/rounding.py:40-60` reads the checkout's origin as
the repository, the path from the current directory, and the lines as of the newest commit
of HEAD that the origin's default branch holds; it warns when the file differs from that
commit in the checkout. When the indexed head does not contain that commit yet, as right
after a pull, the command reads the lines at the indexed head, where the checkout's line
numbers may name other lines: it says so on standard error, and `--json` adds
`at_commit_refused` (the commit and the refusal) to the answer. Any other refusal exits 2.
Outside a checkout, with `--namespace` and no `--repo`, or with a `--repo` that names
another repository than the checkout's origin, `--repo` or `--namespace` names the
repository and the path is sent as given.
When the runs could not be read (`links_unread`), the command still prints the pull
requests and names the missing part on standard error. In Python,
`await agent.code.why("src/billing/rounding.py", 40, 60)`.

## Pre-PR duplicate check: `code.pr_check`

An agent about to open a pull request passes the draft and gets one of three verdicts:
`duplicate_of` (an open PR is already doing this, or a merged one already did),
`related`, or `none`.

```python
from loom import Agent

async with Agent(org="acme", namespace="code-widgets", agent="pr-bot") as bot:
    check = await bot.call(
        "code.pr_check",
        title="Retry the upload when the token expires",
        paths=["src/upload/client.py"],
        symbols=["UploadClient.send"],
        issues=[1432],
    )
    if check["verdict"] == "duplicate_of":
        for item in check["items"]:
            print(item["pr_number"], item["state"], item["evidence"])
```

The same call over HTTP is `POST /v1/code.pr_check`, and over MCP the tool is
`loom_code_pr_check` (in the `coding` and `tracker` toolsets). A title, changed paths or
an issue number is required.

Candidates come from Loom's own ledgers through four legs, with no GitHub call:

| Leg             | Reads                                                                                                                    |
| --------------- | ------------------------------------------------------------------------------------------------------------------------ |
| open PRs        | every open PR in `code_gh_items`: its title and the files its `refs/pull/N/head` touches (no body)                       |
| closed unmerged | PRs closed without merging in the last `LOOM_CODE_PR_CHECK_CLOSED_DAYS` (180): "someone tried this"; capped at `related` |
| merged, by path | merged PRs that touched the draft's `paths`                                                                              |
| merged, by text | merged PRs whose text scores against the draft's title and symbols, and merged PRs closing the same `issues`             |

Each candidate is scored by one fixed rule: the share of the draft's title and symbol
tokens it carries (weighted by rarity), a small body term for merged PRs, path overlap
in both directions, and whether it closes an issue the draft names. There is no labelled
set to fit the weights on, since duplicate PRs are closed, not merged. The answer says
`epistemic: "heuristic"`, and a title alone never reaches `duplicate_of`.

| Setting                                  | Default | Effect                                                                  |
| ---------------------------------------- | ------- | ----------------------------------------------------------------------- |
| `LOOM_CODE_PR_CHECK_DUPLICATE_THRESHOLD` | 0.55    | score at which a candidate is `duplicate_of`                            |
| `LOOM_CODE_PR_CHECK_RELATED_THRESHOLD`   | 0.2     | score at which it is `related`                                          |
| `LOOM_CODE_PR_CHECK_MERGED_DAYS`         | 365     | merged PRs older than this do not vote as duplicates                    |
| `LOOM_CODE_PR_CHECK_MASS_FILES`          | 200     | a candidate touching more files is a mass change; its files do not vote |

`tracker.duplicate_check` is the issue-side sibling: on a `none` or `related` verdict it
carries `code.pr_check`'s PRs that may already address the draft as `related_prs`
([tracker overview](../tracker/overview.md#duplicate-check)).

## Bisect candidates: `code.bisect_candidates`

Given a reported bug, which merged PRs should an engineer investigate first?
`code.bisect_candidates` prioritizes candidates; it is not an automated `git bisect`.
It does not build the repository, run tests, reproduce the report, discover good and bad
versions, or prove that a candidate caused the bug. A candidate's score is an
investigation ranking, not a probability of causation.

The regression boundary comes from evidence recorded before the call:

| Window input                  | Where it comes from                                                                                                               | What Loom does with it                                                                                                                              |
| ----------------------------- | --------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------- |
| `bad_version`, `good_version` | A user, CI job, support workflow or testing agent has observed the bug on the bad release and observed the good release as clean. | Scans the releases between those observations. Loom does not retest either release.                                                                 |
| `issue_number`                | The linked tracker issue already has `reproduces_on` and `clean_on` triage observations, populated by the tracker workflow.       | Reads those observations when explicit versions were not supplied. The existence of an issue or triage value is not proof that the report is valid. |
| `after`, `before`             | The caller knows only an approximate merge-time interval, such as the last known-good date and first-seen date.                   | Narrows the PR-history scan to that interval; the dates are bounds, not reproduction results.                                                       |
| `bad_sha`                     | The caller knows a commit at or before the first observed failure.                                                                | Resolves the commit time on the repository mirror and uses it as `before` when `before` is absent. It does not run the commit.                      |

The caller then supplies whatever report evidence it has: crashing frames (`symbols`),
source `paths`, `patterns`, free `text`, an `issue_number` and, when known, a `fix_pr`.
When no precise release range is available, repository-history fallback uses the recent
history retained for this scan (`LOOM_CODE_BISECT_HISTORY_DAYS`, default 90), which is a
broader and less precise investigation window.

1. Frames resolve to files through the code index.
2. The candidate scan reads the merged, non-derivative PRs whose first release lies in
   the window and that touched those files, ranked by the frames their diff names. With
   a linked tracker it scans the tracker's PR diffs; the previously recorded triage
   columns of `issue_number` (`reproduces_on`, `clean_on`) can supply the window. With no tracker,
   or a tracker holding no changed files, it reads the repository's own PR history
   (`LOOM_CODE_BISECT_HISTORY_DAYS`, default 90), and the answer says
   `candidates_from: "code_history"`.
3. With no frame (a wrong-result report) and an `issue_number`, the scan is bounded by
   the issue's rarest identifiers in the window's diffs, the component's directories and
   the fix's files; `wideners` chooses which, `widened_by` says which applied.
4. Report-time fusion fuses the diff scan with vector, lexical, path, subtree and
   recency ranks; a PR the report names as introducing the bug leads. When the fused top
   is weak (margin over #2 under 0.1 and not a report-named suspect), a wider window
   (12 releases, or `LOOM_CODE_BISECT_WIDE_DAYS`) joins and one LLM call reranks the top
   20 (`LOOM_CODE_BISECT_LLM_RERANK_MODEL`; a timeout keeps the fused order), or
   `rerank: true` asks for it.
5. A report naming no fix and no issue borrows the fix of the issue the duplicate check
   matches, inside `LOOM_CODE_BISECT_DUPCHECK_TIMEOUT_S`.

Each candidate carries marks (backport, revert, reverted, re-land, whitespace- or
rename-only, `touches_symbol` from the diff's hunk headers); `marks: false` returns the
bare ranked list. Which paths count as source code is the tracker's
`bisect.code_prefixes` ([record contract](../tracker/record-contract.md#source-entry-options)).
The rerank needs a real LLM provider; the other stages run on the stock stack once PR
history is loaded. The bisect settings are listed in the
[configuration reference](../../reference/configuration.md#code).

The example below ranks the merged PRs that landed between a good release and a bad one
and touched the files of a crashing function. `bad_version` is the first release where the
bug was seen and `good_version` the newest release seen clean; Loom tests neither.

The version window needs a tracker namespace linked to the repository whose PR records carry `minor_version` (the [record contract](../tracker/record-contract.md)). With merged-PR history alone
(`LOOM_CODE_PR_HISTORY_ENABLED` or `loom code backfill-prs`; see [first index](../../operations/code-index-operations.md#first-index)), the versions
do not bound the scan: the op reads the last `LOOM_CODE_BISECT_HISTORY_DAYS` (90 by default) instead.

```python
from loom import Agent

async with Agent(org="acme", namespace="code-widgets", agent="triage-bot") as bot:
    result = await bot.call(
        "code.bisect_candidates",
        bad_version="26.3",
        good_version="26.2",
        symbols=["UploadClient.send"],
    )
    for candidate in result["candidates"]:
        print(candidate["pr_number"], candidate["score"])
```

The candidates come back ranked. The `score` says which PRs to investigate first; it does
not show that a PR caused the bug. An engineer or a CI job still has to reproduce the
bug and test the candidates.

The final verification remains external to this operation: an engineer, CI workflow or
testing agent must reproduce the issue and test the ranked candidates.

## Backport gaps

`code.backport_gap` names a merged fix (`pr_number`) or the issue it closes
(`issue_number`, resolved through the tracker's `fixes` edges or a recovered link) and
answers per release-branch namespace of the same repository, newest first, or the
`branches` you name (namespaces or versions such as `26.4`). Three legs meet: the backport
record (the tracker's `is_backport_pr`, `upstream_pr_number` and `base_branch`, beside the
branch ledger's merged backports), the fix's first release (a branch cut at or after it
carries the fix), and whether the functions the fix's hunks touch exist on each branch.

| Verdict        | Means                                                                                                                                |
| -------------- | ------------------------------------------------------------------------------------------------------------------------------------ |
| `gap`          | no backport, the branch predates the fix, and the touched functions (or files) are present; `cherry_pick` names the PR and merge sha |
| `pending`      | a backport PR exists and is open                                                                                                     |
| `covered`      | a backport merged, the branch was cut at or after the fix's first release, or the issue's `fix_versions` names the branch            |
| `not_affected` | every touched function (or file) is absent on the branch                                                                             |
| `unknown`      | the record was unavailable while the code is present, the presence check ran out of time, or the branch has no version to match on   |

A symbol-level `gap` is a lower bound: the code exists on the branch, which does not
prove the bug does.

- `exact: true` checks the patch per hunk. Removed lines still present and added lines
  absent make `gap` exact; added lines present, removed lines gone and no backport
  recorded make `not_affected` exact.
- `history: true` (implies `exact`) also reads the branch's tree and history in the
  mirror for rows the lines leave undecided.
- `presence.patch` shows the mode and the overlaps as evidence.

`code.backport_gaps` is the set-wide report: every fix of the last 90 days that
maintainers labelled for backport, per release branch, gaps first. The
`code_backport_gaps` worker writes it nightly into `loom.code_backport_gaps` by running
`code.backport_gap(exact, history)` per fix (`LOOM_CODE_BACKPORT_GAPS_ENABLED`, default
on, effective only with `LOOM_CODE_PR_HISTORY_ENABLED`); the op reads that table.
`wanted_only: false` includes unlabelled fixes. Every branch namespace is authorized
before it is read, failing closed.

## Branch diff

`code.branch.diff` takes `namespace`, `against` (another namespace, usually the trunk's) and
an optional `path_prefix`, and answers what the two indexes hold differently: the files
added, removed and changed (judged by blob), then the definitions added, removed or changed
on those paths, from the tree-sitter symbol rows. A definition counts as changed when its
signature, the length of its line span or its text differs (`reasons`: `signature`, `size`,
`body`). The text is compared through the content hashes of the chunks that carry the
definition's text, so a one-line fix inside a body is a change: a function or container
chunk is the definition's by its first tag, and a chunk that packs several SQL test
statements (with statement records on) is every one of those statements', since its text
cannot say which of them changed. One that only moved down the file because lines were
added above it is counted in `definitions_moved` and not listed. A definition no chunk
carries (one nested in another's chunk, or a body-less declaration a container's skeleton
lists) is compared by signature and span only; the enclosing definition carries its edit.

It compares the two **indexed heads, tip to tip**, and pins both `git_head` values in the
answer (`head`, `base`). A change already on `against` and absent from `namespace` shows as
a removal, so `divergence` states how the heads relate: their `merge_base`, and `ahead` and
`behind`, the commits each head has that the other lacks. A branch with `behind: 0` is up
to date with `against`, and its removals are its own; otherwise some may be additions made
on `against` after the fork. The divergence is read from the git mirror both namespaces
share, never cloned or fetched for this: two git reads, each bounded at 2 s. Without that
mirror on the serving process, with a head the mirror lacks, or when git fails or runs out
of time, it is `unknown` with a `reason`, and the rest of the answer stands. If a head moves, repeated file or definition reads disagree, or
the checks find an unfinished publish, `heads_stable` is false. This applies to both
sides and to overlap rows. A deletion can retire all of a file's chunks before changing
its file row. On a compared path, and for an overlap row on every path the diff names,
a live file row that still records chunks over an entirely tombstoned cohort is evidence
of that retirement. Live chunks without a
definition tag also count, including those of a file that has settled on a constant.
A repair at the published head can tombstone rows while `git_head` stays fixed. A
finished heal, backfill batch, or path retirement records the identity and version
of the tombstones it wrote. The branch diff settles those rows at that head. A retry
that writes no tombstones leaves earlier unverified tombstones unsettled.

The git checks compare captured commits with the pinned head and file blobs with its
tree. After a history rewrite, a commit outside the pinned head's ancestry can supply
unchanged definitions when the blob at every captured path matches the pinned tree.
The file check includes tombstones within the request's prefix, and limits a sibling's
check to the overlap paths. When the mirror holds the head, a tombstone scan that
exceeds its file limit leaves `heads_stable` false. The tree check skips a missing
mirror or a head it has yet to fetch. A tree listing that exceeds its budget sets
`heads_stable` to false, as does a read of the branch's ignore file or `.gitattributes`
that does not finish inside the same budget.
The index reads use sequential consistency, and a provenance lookup that runs past
the Git read budget leaves its `as_of` block empty and names
`code_index: as_of_unread` in `degraded`. A true result reports
agreement of the available checks. An older worker can publish without a cursor,
and rows outside the checks or invisible to them can escape the fence.

Both namespaces are authorized before any read, failing closed: one the caller cannot read
refuses the call, as in every named fan-out. `overlaps: true` adds the other namespaces of
the same repository that change a definition `namespace` changes against the same
`against`; a candidate the caller cannot read, or that has no index yet, is skipped and
named in `overlaps_skipped`. At most 16 readable candidates are compared; an unreadable one
takes no slot. Each list is cut at `limit`
(default 100, at most 500). Only the file lists (`files_added_total`, `files_removed_total`,
`files_changed_total`) and the definition lists (`definitions_total`, and each overlap's own
`definitions_total`) carry a total; `overlaps` and `overlaps_skipped` carry none, and
`truncated` is true when any list, those two included, was cut. There is no continuation,
so narrow a large answer with `path_prefix`. A side that holds more than 200,000 files under the prefix
refuses and asks for a narrower one, and the definitions of at most the first 2,000
differing paths are read (`definitions_complete` says when more differ).

## First build

`code.first_build` takes a commit `sha` or a merged PR's `pr_number` and answers which CI
build first carried it. It needs the linked tracker's `version_history` table: a run
naming the sha is exact; otherwise the bases of the runs after the merge are checked on
the mirror (`git merge-base --is-ancestor`, at most ten) for the earliest descendant, and
the answer is a lower bound.

## PR and tracker planes

A maintainer links trackers to a repository with `code.repo.set_source`, primary first
([tracker overview](../tracker/overview.md)). Then:

- `code.bisect_candidates` scans the tracker's PR diffs and checks suspects against
  known fixes;
- `code.backport_gap` reads the backport record, and `code.first_build` the tracker's
  CI runs;
- `code.history` and the history parts of `code.search` and `code.ask` carry the
  tracker record beside the PR when a binding resolves and the caller may read it;
- `code.context_pack` can include tracker items (`sections=["qa"]`).

Without a tracker the ops answer from the PR plane where they can, and name the
tracker-only parts as missing.

## Every action on every surface

One row an action, one column a surface. A cell that names no way to take the action says
why.

| Action                                              | Op and fields                                                                                      | MCP                                                                          | Python SDK                     | TypeScript SDK                 | CLI                                                                             | Dashboard                                                | Claude Code plugin                                                                    | Codex plugin                                                                          |
| --------------------------------------------------- | -------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------- | ------------------------------ | ------------------------------ | ------------------------------------------------------------------------------- | -------------------------------------------------------- | ------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------- |
| Read a review brief in call order                   | `code.review_brief` with `order: "reading"`                                                        | `loom_op` with `op="code.review_brief"`                                      | `CodeClient.review_brief(...)` | `client.code.reviewBrief(...)` | `loom call code.review_brief pr_number=<n> order=reading --namespace <code-ns>` | None: the dashboard does not open review briefs.         | None: the plugin does not read review briefs.                                         | None: the plugin does not read review briefs.                                         |
| List the runs linked to merged pull requests        | `code.history` (`runs` on each row), `code.review_brief` (`runs`, and `run_rows` in its rationale) | `loom_code_history` on the `all` toolset; `loom_op` with `op="code.history"` | `CodeClient.history(...)`      | `client.code.history(...)`     | `loom call code.history path=<path> --namespace <code-ns>`                      | None: the dashboard does not list a pull request's runs. | No hook reads it; the agent calls it through `loom_op`, as the `loom-code` skill says | No hook reads it; the agent calls it through `loom_op`, as the `loom-code` skill says |
| Review an open pull request with its runs' evidence | `code.review_brief` with `open: true` (`runs` with `checks` and `requirements`)                    | `loom_op` with `op="code.review_brief"`                                      | `CodeClient.review_brief(...)` | `client.code.reviewBrief(...)` | `loom call code.review_brief pr_number=<n> open=true --namespace <code-ns>`     | None: the dashboard does not open review briefs.         | None: the plugin does not read review briefs.                                         | None: the plugin does not read review briefs.                                         |
| Why a line exists                                   | `code.why` with `path`, `start_line`, `end_line`, `repo`, `at_commit`                              | `loom_op` with `op="code.why"`                                               | `CodeClient.why(...)`          | `client.code.why(...)`         | `loom why src/billing/rounding.py:40-60 --repo <owner/name>`                    | None: the dashboard does not show why a line exists.     | None: the plugin does not call `code.why`.                                            | None: the plugin does not call `code.why`.                                            |

## Limits and failure modes

- **No history, no answer.** With `LOOM_CODE_PR_HISTORY_ENABLED` off and no
  `backfill-prs`, the history tables are empty and the ops answer with nothing to rank.
- **History stops at the indexed head.** A change merged after the newest one the
  indexed commit contains is left out of ranking and linking, and reads as unknown by
  its number or its merge commit ([the bound](#history-stays-inside-the-indexed-head)).
  These follow the forge or the branch and are not bounded: an issue and an unmerged
  PR in the issue and PR mirror (kind, title, state and dates, with no files), the
  tracker's records other than the builds `code.first_build` reads, and the lag and
  `clone_head` of `code.index_status`, which say how far the branch is ahead of the
  index. An open PR that branched from a commit after the indexed head is read against
  the index like any other, so a definition its base has and the index lacks reads as
  one the PR adds. A PR merged by squash or rebase after the head that neither the
  ledger nor the issue and PR mirror holds reads as an open one while its
  `refs/pull/N/head` is on the mirror. A review brief stored while the head held its merge is
  served by a host without the mirror when the ledger has no row for its PR. A test-map
  row mined from a later change stays until the next `code_graph_stats` pass
  (`LOOM_CODE_GRAPH_STATS_INTERVAL_SECONDS`, a week) retires it, and is not retired in
  a namespace whose history inside the head yields 20,000 co-change pairs or more.
- **Anonymous GitHub access** covers public repositories at the public rate limit; review
  comments, the issue mirror and the history-window walk need a token.
- **Open PRs are not indexed code.** `code.pr_check` sees an open PR's title and files,
  not its body or its symbols.
- **Heuristic verdicts.** `code.pr_check` is uncalibrated by design; `code.blame_range`
  is exact only for "last touched"; `code.bisect_candidates` ranks suspects and never
  names a culprit as fact.
- **Tracker outages degrade, never fail.** A tracker read that times out or trips its
  breaker sets `tracker_unavailable`; the PR-plane legs still answer.

## Related

- [Tracker overview](../tracker/overview.md) and [record contract](../tracker/record-contract.md)
- [Adding repositories](repositories.md)
- [Code index operations by question](operations.md)
- [Code index architecture](../../architecture/code-index-architecture.md)
- [Operations reference](../../reference/operations.md#code)
- [The Loom-Run trailer](../runs.md#the-loom-run-trailer), which names the run that made a commit
