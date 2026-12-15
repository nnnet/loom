# Code index architecture

This page is the inside view of the code index: how files become chunks, symbols and
edges, and how the two tiers stay current. What each op answers, the languages and their
depth, and how to read `as_of` are in the
[code index overview](../features/code-index/overview.md) and
[freshness](../features/code-index/freshness.md). Running it (clones, backfills, the compiler tiers)
is in [code index operations](../operations/code-index-operations.md).

## Goals and non-goals

| Goals                                                                                                    | Non-goals                                                                                            |
| -------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------- |
| Per-merge freshness of the fast tier from a poll of a local bare mirror; no inbound webhook.             | Indexing a working tree. Uncommitted and unpushed changes are never in the index.                    |
| Exact call, override and inheritance edges where a compiler indexer exists; graded heuristics elsewhere. | Running a compiler in the server process. SCIP producers run in subprocesses of the workers process. |
| Idempotent ingest: unchanged bytes yield the same rows and cost no embedding.                            | A general-purpose code host. The index is read-only reference data keyed by namespace.               |
| Every answer names the commit and tier it read, and says why an empty answer is empty.                   | Hiding staleness. A lagging tier is reported.                                                        |
| A new language lands without re-indexing the others.                                                     | Equal depth for every language ([languages](../features/code-index/overview.md)).                    |

## One namespace, one branch

A code namespace is one repository branch at one commit. It has `kind='code'` in
`loom.namespaces` (`code/app/index/registry.py`, `ensure_registered`), holds no
memories, and keys every `code_*` row by `(org, namespace)`. Loom keeps one bare git
mirror per repository, a cache of the remote recorded in ClickHouse: `code_ingest` clones
a missing one (or `loom code init` does, ahead of time) and fetches it on every pass.
`server/code/app/index/gitrepo.py` shells out to `git`; it has no working tree and writes
nothing except `fetch`. Branches of one repository share the mirror.

CLI backfills resolve sibling imports and re-exports from the mirror at the pinned
backfill commit, including their edge reconciliation pass. Search chunks can carry
doc comments and overlapping context, so their concatenation is not authoritative
source text for parsing a sibling module.

Sibling text, Python layouts, workspace registries, module indexes, compiler configs
and barrel targets cache by tenant and namespace plus the pinned Git directory and
commit. Concurrent passes share a pending read only within that source. Indexed-text
reads use a separate cache scope. Each cache expires entries and bounds their count;
the text cache also bounds the bytes it holds. Python ingestion resolves its layout
before chunking and passes the layout snapshot to facet extraction; chunking threads
do not access the mutable cache.

A history read (`blame_range`, bisect, `first_build`, a lesson's code check) on a host
without the mirror clones it once in the background
(`server/code/app/index/mirrors.py`, `history_dir`). A read that names its op waits up
to 10 s for the clone it started, or what is left of the op's latency budget, whichever
is less; the others answer `no_git_mirror` until it lands. After the clone, the ledger's merge
commits the clone lacks are fetched by sha and pinned: a merge made on a staging branch
upstream has since deleted is in the worker's mirror (never pruned) but not in a fresh
clone. A present mirror answers as it is; one that lacks the indexed head fetches the
branch in the background. A head that is not the branch's (a PR head) is not fetched.

This puts a full copy of every mirror on every serving host asked about it, which is
the point (any host answers history reads after a move or a scale-out) and the cost
(disk per host: a repository's size each). `LOOM_CODE_HISTORY_CLONE_ON_READ=false`
turns it off: only the worker's host clones, and a history read anywhere else answers
`no_git_mirror`.

Repository entries come from two sources, merged:

| Source            | Read by                           | Notes                                                                                                      |
| ----------------- | --------------------------------- | ---------------------------------------------------------------------------------------------------------- |
| Environment       | `code/domain/index/repos.py`      | `LOOM_CODE_REPOS_JSON`, or the scalar `LOOM_CODE_*` settings.                                              |
| `loom.code_repos` | `code/app/index/repo_registry.py` | Self-service rows, by `row_kind` (below). A private remote's token is stored encrypted and never returned. |

A `loom.code_repos` row's `row_kind` says what it is:

- `page`: a branch added from the page, or a retired operator entry: `code.repo.remove`
  and `code.repo.remove_all` write a removed `page` row for the entry's namespace. Either
  keeps an operator entry off its namespace, removed or not.
- `access`: an operator entry's classification and join policy.
- `''`: a row written before the column, read as the access row of an operator entry's
  namespace and as a branch added from the page elsewhere.

`configured_repos()` reads an in-process snapshot refreshed at boot, on every ingest
pass and after an add. Until the snapshot's first read it raises `RegistryUnread`
(self-service on), since the entries a page namespace skips are not known yet; the
modules that decide access read `config_entries()`, which lists the entries before that
read with none org-readable (`tests/unit/test_repo_snapshot_contract.py`). An op that
needs the full list answers 503 in that window; memory reads, search and
`memory.for_file` answer without code links. A code call naming no namespace defaults to
`LOOM_CODE_NAMESPACE` only when no member added that namespace from the page or retired
it. Retiring an entry (`code/app/index/retire.py`) deactivates its rows, registers an
erasure saga over what Loom stores in the namespace (its `code_*` rows and any memories
and documents; not the copies an external trace backend holds, which `erasure.request`
with scope `namespace` erases), and then removes the mirror when no other entry uses it on
the host that served the call; every other host's sweep removes its own copy. An operator
entry is retired only when its namespace's directory row has `kind = code`: the
configuration may name a namespace that held memories before the index.

`configured_repos()` and `config_entries()` derive the operator's entries on every call:
a parse of the configuration, and a `realpath` and a `stat` of each entry's clone
directory. A lookup of one entry (its classification, its trunk, whether it is a
repository) derives them all. These calls and passes make one for every entry, memory,
search hit, directory row, grant, changed file, fix, namespace a token names or code name
a document mentions, and run that loop inside `repos.derived_once()`:

- `code.repos`, whose gate reads each entry's classification;
- `code_link_reads.stale_links` and `repo_scope.repo_names`, which ask each entry for its
  repository's trunk;
- `namespace_resolve.suggestable`, the namespaces a refusal may name, which asks each
  entry for its classification;
- the reads behind `namespace.validate`'s code checks (`code_unlinked.unlinked`,
  `code_renames.planned`), which ask each memory for its repository's trunk;
- the reads that keep a memory's links only while they are of it as it is now
  (`annotate_hits` on a search, `hit_memories` on the code grounding of `memory.ask`,
  `current_links`), which ask each memory for its repository's trunk, and
  `annotate_hits`' gate for each link's repository;
- `namespace.browse`, which asks each code row for its entry;
- the lessons of a code answer (`result_lessons.lessons_for`), which ask the namespace
  searched, each lesson namespace and each linked memory for their trunk;
- the link worker's pass (`memory/workers/code_links.py`), which asks each queued memory
  for its trunk and each repository that holds a link for its entry;
- the watch notifier (`watches.notify_once`) and the embed pass
  (`embed_recovery.run_pass`), which ask each namespace with work for its entry;
- the ingest pass and a host's mirror round (`mirrors.host_round`), which ask each entry
  whether it is restricted. The round's sweep runs after the block: it reads the
  configuration errors of its own derivation;
- the failing-tier read on the registry's refresh timer (`tier_health.refresh_failing`)
  and the health problem's read of it (`tier_health.problem_rows`), which ask each
  failing tier's entry whether it is restricted;
- a token mint (`service_accounts.create`, `personal_tokens.create`, `admin/token.mint`),
  which asks each namespace the token names whether it is restricted and whether it is a
  repository; `service_accounts.create` and `personal_tokens.create` also ask each
  restricted one for the tracker bound to it;
- `namespace.list_mine`, which reads the configured kinds and asks each grant a token
  inherits from its creator whether its entry is restricted;
- `memory.for_file`, which asks each extra namespace and the request's `repo:` tag for
  their trunk, each link for the trunk its memory names, and the gate for each of them;
- the link recheck that `code.refresh` asks for (`code_link_recheck.recheck_repository`),
  which asks for the repository's entry at each git read and file read, and each link it
  moves for the trunk its memory names;
- the risk refit of the graph statistics pass (`graph_stats._refit_jit_risk`), which asks
  each entry for the tracker bound to it and that tracker whether it is restricted;
- the backport-gap pass (`code/workers/backport_gaps.py`), which asks each trunk for the
  tracker bound to it and each fix for its trunk's release branches;
- a document's decision extraction (`decision_extract.extract_document`), which asks the
  document's namespace and the repository for their trunk and their gate, and looks up
  each code name the document mentions. A write it leaves running when it ends derives
  the entries itself.

Within the block the task derives the entries once. A registry snapshot that replaces
the one the block read is read at the next call, so a branch added from the page or a
maintainer's restriction made while a pass runs applies to the rest of it. No task reads
what a block held once it has ended. A lookup outside a block derives them each time.

### A repository's branches

The entries of one org whose `repo` spells the same repository, whatever remote each
fetches it from, are the repository's members, and `repo_members(org, repo)` in
`code/domain/index/repos.py` is the one place that lists them. They come in the
Repositories page's branch order: `master` or `main` first, then release branches newest
first, then the rest by name. The first is the repository's trunk, and its namespace is
the repository's documents namespace, so every branch reads one set of documents under
the repository's own access rules.

A request names a branch as `<repository or namespace>@<branch>` in `namespace`
(`namespace_resolve.resolve_branch`, run by the HTTP and MCP admission sequences alike).
`@` is not a namespace character (`server/core/naming.py`), so the form never collides
with a namespace name. The gate then authorizes the namespace the name resolves to,
exactly as it authorizes a namespace named directly, and a branch the repository does not
index, or the caller cannot read, answers `UNKNOWN_BRANCH` naming the branches the caller
can read.

## Git mirrors on every replica

Every serving process can answer a history read (blame, bisect, citations, PR
overlays, commit coverage), so every host keeps its own bare mirrors
(`code/app/index/mirrors.py`). A mirror is a cache of its remote: ClickHouse names the
remote, and any host can rebuild the mirror from it.

- **Warm-up.** At boot each process clones the mirrors of the indexed entries it lacks,
  `LOOM_CODE_MIRROR_WARMUP_CONCURRENCY` at a time, each after a random wait of up to
  30 s, so N replicas starting together do not all clone from GitHub at once. Clones
  run in the background: readiness does not wait for them.
- **The cost of a new disk.** A host with an empty `LOOM_CODE_REPOS_ROOT` makes a full
  bare clone of every indexed repository (several GB for a large one) before its
  history reads answer. Warm-up stays on by default because a new replica must build
  its caches without an operator; put `LOOM_CODE_REPOS_ROOT` on a volume that outlives
  a rollout to pay it once per volume, not once per pod. The clones are full, not
  `--filter=blob:none`: a partial clone fetches each missing blob from the remote while
  `git blame` runs, which makes a history read a network read and would reach the
  remote outside the repository-job sandbox.
- **The gate.** Every history read goes through `mirrors.history_dir`, which returns
  the mirror of the namespace's own repository entry or why there is none. For a
  namespace no entry indexes, `history_dir` answers
  `no_git_mirror: the namespace has no repository entry` and reads no mirror, the scalar
  entry's (`LOOM_CODE_*`) included. The PR overlay checks the entry before that and
  answers `overlay_note: no_repo_entry`. Until the mirror is there the read answers
  `no_git_mirror: cloning <entry>` (or why it will not be cloned here) instead of a git
  error, and starts the clone if none is running. `LOOM_GIT_HISTORY=none` turns history
  off on a host: those reads answer `no_git_history`. A read that serves without the
  mirror asks with `clone=False` and starts no clone: `code.recent_commits`, `code.read`,
  a review brief built from the ledger or from a posted post-image, and the memory link
  pass, which leaves an entry's first clone to the ingest pass. Its answer names the
  state the clone is in (`cloning <entry>`, `<entry>: clone failed (…)`,
  `<entry> not on this host yet`). The ancestry check of a memory's use guidance asks
  `present_dir` and starts no git without the mirror: it reads as unknown. The
  publication of the history bound tests the mirror directory alone (`dir_on_disk`),
  whatever `LOOM_GIT_HISTORY` says: a pass that cloned its mirror publishes the bound of
  what it indexed, and a host without the directory starts no git and leaves the row to
  a pass on a host that has it.
- **An entry indexed by another Loom instance** (`indexer: "external"` on an entry of
  `LOOM_CODE_REPOS_JSON`, `repos.externally_indexed`) has no mirror on any host. For it
  the gate answers `no_git_mirror: <entry> is indexed by another Loom instance` before it
  reads `LOOM_GIT_HISTORY` or the disk, so a directory left at its `git_dir` serves no
  read, and `present_dir` and `dir_on_disk` answer that there is none. No loop names its
  mirror: the warm-up and the host loop pass it over, `/v1/health?include=mirrors` and
  `loom doctor` do not count it, and the sweep takes a mirror or checkout left from the
  time this deployment indexed it as one no entry names. `clone_mirror` and
  `fetch_mirror` return the same reason and take no lock. The ingest pass writes the
  entry's directory row and then leaves it alone
  (`ingest_pass._without_indexed_elsewhere`), every compiler tier passes it over
  (`compiler_tier.run_tier`), and `code.refresh`, `code.reindex` and
  `code.repo.add_branch` refuse it with `INDEXED_ELSEWHERE`
  ([the entry](../operations/code-index-operations.md#an-entry-indexed-by-another-loom-instance)).
- **The host loop.** Only the leader asks the remote what changed (`ls-remote` of the
  extra branches and the PR heads). What its pass fetched is in ClickHouse: each
  entry's branch tip (`clone_head`), the open PRs' heads (`code_gh_items.head_sha`) and
  the ledger's merges. Every `LOOM_CODE_MIRROR_FETCH_INTERVAL_S` each host reads those
  and fetches, by name, only the branches and PR heads its mirror holds at another sha,
  plus a page of ledger merges it lacks; a host that is current makes no network call.
  Extra branches are not followed on other hosts: a fresh clone carries every branch
  the remote had, and the merges on them come through the ledger. One process per host
  does each mirror's round, and every fetch into a mirror (the pass's, the host loop's,
  a read's) holds the mirror's `.fetch-lock`; the pass's fetch also counts as the host's
  round for the interval. The same loop runs `git gc --no-prune` when due and sweeps
  `LOOM_CODE_REPOS_ROOT`: mirrors, `checkout-*` trees and mirror lock files no active
  entry names (restricted entries included) and half-done clones. It sweeps nothing
  when the registry cannot be read.
- **Sandbox.** A host without the repository-job sandbox clones or fetches a
  self-registered entry with a network remote only where
  `LOOM_CODE_SELF_SERVICE_GIT_UNSANDBOXED` is set, on the read path as in the worker
  (`compiler_tier.unsandboxed_skip`). The entry's compiler tiers are skipped there
  either way.
- **A forward proxy.** With `LOOM_CODE_GIT_PROXY_URL`, every clone and fetch above
  (the pass's, the host loop's, a read's), the `ls-remote` before an add and a
  checkout's submodule update connect through the operator's proxy as the entry's
  `git_proxy_identity`, else the deployment's default (`code/app/index/git_proxy.py`).
  The proxy and its password are added where a repository job starts as a plain
  process (`sandbox.run_job`), to the environment of that one git process: not to
  `auth_env`, whose git settings a build harness copies, and not to a sandboxed job,
  where repository code runs. A job that cannot go through the proxy is refused with a
  fixed reason, so git never connects directly; a host that runs the sandbox, whose
  egress proxy is not chained through this one, refuses network git while the setting
  is set. A host round fetches a shared mirror as its first entry
  ([git through a forward proxy](../operations/code-index-operations.md#git-through-a-forward-proxy)).
- **Merges the remote lost.** A ledger merge the remote no longer serves ("not our
  ref" in two calls, so one transient refusal does not count) is recorded in the
  mirror (`loom-unpinned-merges`), never asked for again, and
  counted in `/v1/health?include=mirrors` (`mirrors.unpinned_merges`) and `loom doctor`.
- **The leader** clones a missing mirror in the background too, so one long clone
  does not hold up the other entries of its pass; an indexed entry keeps its
  Repositories-card stage while its mirror is cloned again on a new host.
- **Erasure.** Mirrors and checkouts hold repository content, not memory content: the
  erasure census does not count them. A removed repository's copies go with the sweep
  on each host.

`/v1/health?include=mirrors` carries `mirrors`: how many of this host's mirrors are `ready`
and `cloning`, and `failed` and `absent` counted by reason. It answers without a token, so
it names no entry. Disk use is the size of every mirror on every host: N replicas hold N copies.

## Components

```mermaid
flowchart LR
  GH["Git remote"] -- fetch --> BC[("bare mirror")]
  BC --> CI["code_ingest<br/>(fast tier)"]
  CI --> P["parse: treesitter.py,<br/>lang_* lanes"]
  P --> CH["chunker.py"]
  P --> ED["edges_treesitter.py,<br/>dependents.py"]
  CH --> CC[(code_chunks)]
  P --> CS[(code_symbols)]
  ED --> CE[(code_edges)]
  CI --> CF[(code_files)]
  CI --> ST[(code_index_state)]
  BC --> SD["code_scip_*_delta<br/>(compiler tier)"]
  SD --> AP["scip_delta apply"]
  UP["code.scip_ingest"] --> AP
  AP --> CS
  AP --> CE
  CC -. "stub dim=0" .-> ER[code_embed_recovery]
  ER --> CC
  API["GitHub API"] --> PH[code_pr_history]
  PH --> PRT[(code_pr_history<br/>code_pr_reviews<br/>code_gh_items)]
```

## Fast tier: `code_ingest`

`server/code/workers/ingest.py` polls every `LOOM_CODE_INGEST_INTERVAL_SECONDS`;
`code.refresh` triggers a pass from CI. Per entry, each pass:

1. **Fetches** the mirror and walks first-parent commits from the `git_head` watermark
   in `code_index_state` to the tip, oldest first, at most
   `LOOM_CODE_INGEST_MAX_COMMITS_PER_PASS`.
2. **Re-indexes exactly the changed files** of each commit (`ingest_file` in
   `code/app/index/ingest.py`): parse, chunk, symbols, edges, call guards, the file
   row, and a context pack and review brief for the merged PR the commit names. Then it
   advances `git_head`. A crash re-runs from the last complete commit. Across entries
   the pass takes one commit per entry per round, so a long backlog never holds another
   entry's new commits; a round the budget ends resumes next pass at the entry (org and namespace) it missed.
3. **Walks** with the share `LOOM_CODE_INGEST_WALK_BUDGET_SHARE` leaves: reconciliation
   heals and extractor re-chunks (below).
4. **Brings the Markdown files over as documents** for a repository whose maintainer
   turned them on (`code/app/index/repo_documents.py`), after the walk and inside the
   same budget; an entry that never set the option is not in the step, so a pass the
   budget cut before it names only the entries that hold one. The option is the `repo_documents` row
   of the trunk namespace's `code_index_state`; `repo_documents_head` holds the commit
   the documents were brought to, and the digest of the option and of the entry's deny
   rules that pass ran under. At that commit, option and rules nothing is read.
   Otherwise the pass lists the tree once, drops the paths the entry's deny rules refuse
   (`denylist.Denylist.reason`: its `exclude` globs, its ignore file, the
   `.gitattributes` patterns; not its path prefixes),
   reads the documents stored under `repo-doc:<repo id>:` in keyset pages of the
   documents table's sort key, writes only the files whose blob id or link differs
   through `knowledge.upsert`'s handler, and retires the documents of files that left.
   It writes as `worker:code-repo-documents` with the class `imported`, whatever token
   started the pass, and touches no document another actor holds under the prefix. The
   head row is written once the tree is brought over, and under the Postgres memory
   authority only once none of its commits waits on its publication, so a pass the
   budget cut repeats the comparison. The mirror is a cache: a replica that cloned it
   again compares with the same stored documents and writes nothing twice. A file has
   one document, in the trunk namespace only; its section chunks in `code_chunks` stay
   for `code.search`, and no search op reads both stores. A build one release behind
   that leads the pass runs no such step and leaves the documents as they are.

| Bound                                   | Effect                                                                                        |
| --------------------------------------- | --------------------------------------------------------------------------------------------- |
| `LOOM_CODE_INGEST_MAX_PASS_SECONDS`     | Pass length.                                                                                  |
| `LOOM_CODE_INGEST_PASS_BUDGET_FRACTION` | After this share the pass starts no new units, saves cursors and returns `partial: true`.     |
| `LOOM_CODE_INGEST_SECONDS_PER_FILE`     | Predicts a commit's cost; a commit predicted to overrun starts only as the pass's first.      |
| `LOOM_CODE_INGEST_SLICE_SHARE`          | The most of the commit phase one oversized commit may take before it is sliced across passes. |
| `LOOM_CODE_INGEST_LANES`                | Entries ingested side by side (default 1, up to 8). One entry's commits stay sequential.      |
| `LOOM_CODE_INGEST_ROUND_FILES`          | Files per round inside a commit; reads prefetched in two statements, writes batched.          |

Lanes help because a lane waits on ClickHouse round trips, not CPU.

**Admission.** A file is refused before parsing when it matches the denylist
(`code/app/index/denylist.py`, `LOOM_CODE_INGEST_EXCLUDE`,
`LOOM_CODE_INGEST_IGNORE_FILE`), is binary, or exceeds `LOOM_CODE_INGEST_MAX_FILE_BYTES`.
So `coverage_floor: true` on a grep means every admitted chunk, not every byte.
A path the entry's `embed_exclude` globs name (`LOOM_CODE_EMBED_EXCLUDE` for the scalar
entry) is admitted, chunked and mapped, but its chunks are neither described nor embedded:
they carry the `unembedded by design` marker, which every writer of a vector or a
description honours and the coverage counts skip, the `code_summary` pass writes no card
for them, and code.search reaches them through the lexical leg only. A changed glob
applies to chunks written after it, in both directions (the operations guide's
`embed_exclude` notes name the repair).

### Choosing a parser

`ingest_parse.parse_for_ingest` tries these in order. The order keeps new file kinds out of
the extractor stamp:

1. `treesitter.lang_for_path`: the stamped core (C/C++ with `.h` through the C++ grammar,
   Python, shell, SQL, doc, config). `ingest_parse._lane_language` then re-files CMake
   files and TLC configs.
2. Helm and Kubernetes manifests among config files (`lang_gotemplate`, `lang_k8s`).
3. `lang_detect.detect_by_extension` (`LANG_BY_EXTENSION`).
4. A shebang, then shell detection by Linguist names and ShellCheck directives
   (`lang_detect.detect_shell`).
5. Host files (Dockerfile, Makefile, Jenkinsfile, CI YAML) with `LOOM_CODE_HOST_ISLANDS`
   (`lang_hosts`).
6. Expected-output fixtures, one unembedded chunk per file (`lang_reference`).
7. Any other text, chunked without symbols (`lang_text`).

`code.coverage` reports each language at a `tier`: `compiler` once compiler-tier symbols
are present, `fast` for a language `ingest_parse.fast_tier_langs()` returns
(`FAST_TIER_LANGS`, the `_PARSERS` languages, plus SQL while statement records are on), and
`text_search_only` otherwise. `config` stays `text_search_only` while host islands are on:
they give symbols only to the host files among the config files, and its row counts them.
`text_languages` names the source languages step 7 reads as text, by extension
(`lang_text.TEXT_SOURCE_LANGUAGES`), from a `text_exts` count published with the coverage
row. Text rows of an extension in `lang_text.LANE_EXTENSIONS` whose lane this build parses
predate the lane; they are listed as "(not re-read yet)" until
`loom code backfill --languages` re-reads them.

The parser comes from `ingest_parse._PARSERS`. A failure of that parse, including a missing
grammar or a tree-sitter parse past `code_parse_timeout_s` or `code_parse_memory_mb`
(`bounded_parse`, one parse at a time), degrades to a chunk-only file with
`code_files.index_error` set; `code.index_errors` reports it; a TLA+ spec instead falls
back to its regex reader. A parse past its limits anywhere else takes its caller's
fallback and records no error.
Tree-sitter modules import lazily, so a server with the code workers off boots without the
`code` extras.

### Chunks

`server/code/domain/extract/chunker.py` cuts semantic units, never fixed windows:

| Chunk            | Contents                                                                                                    |
| ---------------- | ----------------------------------------------------------------------------------------------------------- |
| `function`       | One function body. An oversized one splits at top-level statements, each piece prefixed with the signature. |
| `class_skeleton` | A class with method bodies elided.                                                                          |
| `file_header`    | Leading comments and includes.                                                                              |
| `other`          | The rest, grouped.                                                                                          |

Python search responses omit a prefixed class docstring when the skeleton already contains its text.

Files without a tree fall back to whole-line windows; lanes without a grammar, Ruby, C#,
Kotlin, Swift and PHP cut on their symbol spans (`lane_units.span_chunks`: one chunk per
method for Ruby, C#, Kotlin, Swift and PHP, and one per C#, Kotlin, Swift or PHP type that
holds no method). A chunk id is `uuid5("loom://code/{namespace}/{path}#{scope}@{sha16}")`.
It is content-addressed, so an unchanged chunk keeps its id and hash and the embed step
skips it without a lookup. Identical chunks in one file get an ordinal suffix.

Class skeletons carry compacted presentation text, not physical source coordinates.
The chunker retains class source outside method chunks as `other` chunks, including
documentation, declarations, data members and blank separators. These source runs
keep their original line spans even when they are shorter than the general
leftover-chunk threshold. Body reconstruction requires every source line; missing
separators cause an incomplete read even when all member bodies are present.
Skeletons remain available for class summaries, and unmappable chunks still disclose
partial grep coverage. Retaining source adds chunk rows and can add embedding work.
The shared chunker's stamp moves only the chunk stage, across language families;
existing indexes need that stage re-derived before missing source becomes readable.

### Symbols and edges

A symbol id is `treesitter.symbol_id(qualified_name, signature)`: the first 128 bits of
SHA-256 over the name and a normalized signature (whitespace collapsed, defaults
stripped, so overloads differ). The fast tier, the SCIP converter and the read path all
call it, so both tiers land a shared symbol under one id. Python and shell qualify names
by module path, so the many `main()` functions in a test tree stay distinct.

Fast-tier edges (`edges_treesitter.py`, `tier='treesitter'`) are resolved by name and
graded:

| Confidence | Rule                                                                    |
| ---------- | ----------------------------------------------------------------------- |
| 1.0        | Unique definition in the same file                                      |
| 0.8        | Method of the enclosing class                                           |
| 0.6        | Unique match in the repository-wide symbol name table                   |
| none       | Ambiguous or unknown: no edge; recorded in `code_call_sites_unresolved` |

A wrong edge is worse than a missing one, so `code.callers` reports how many sites its
count leaves out. Constructor calls (`T x(...)`, `new T`, `make_unique<T>`) are calls to
`T::T`. Receiver-type modules (`cpp_receivers.py`, `py_receivers.py`, `ts_receivers.py`,
`go_receivers.py`) bind member calls. Edge kinds are `calls`, `includes`, `inherits`,
`overrides`, `uses_type`, `fixture_use`, `reads` and `writes`.

`code.callers` and `code.impact` expand a method to its base declarations through
indexed `overrides` edges or a bounded `inherits` walk from its class. A matching
method name or signature on an unrelated class does not establish virtual dispatch.
A Java row spells a member after a `.` (`Type.member`, as in
`src.main.java.com.acme.Impl::Impl.run`), so for a `.java` path the readers that split a
method from its class, and the member fold of `code.callers` on a class, split at the
last `.` after the `::`. The fold takes only the file's types and methods: the tables,
columns and SQL functions that a Java file's SQL strings create are named under the same
scope (`Analytics.events`) and are never members of a class. The walk from a JVM class
reads the class by qualified name in both tiers and follows both tiers' `inherits` edges,
and reads a base method under both member spellings, because Java and Kotlin classes
extend each other's.
Missing relationships leave the graph answer a lower bound, with the missing-dispatch
cause disclosed when the compiler tier cannot rule it out.

**Dependents.** Edges resolve against a repository-wide name table, so a commit that
adds, removes or re-signs a symbol changes the edges of untouched files that name it.
`code/app/index/dependents.py` re-extracts only those files' edges at the same
commit, up to `LOOM_CODE_INGEST_DEPENDENTS_MAX_FILES`. The overflow waits in
`code_index_state` (`dependents_pending`) and drains through reconciliation, or on
every `code_ingest` pass while reconciliation is off. A
reconciliation that re-ingests, backfills or tombstones files at the branch head changes
the name table the same way, so it runs the same step over the files it changed, under
the same caps. Before each write it records those files' symbols in their own
`code_index_state` row (`dependents_owed`), which no queue writer rewrites, adding to any
record already there. The step reads the change from the rows against that record, then
drops the files it ran over from it; a worker that dies between the writes and the step,
or a step that fails, leaves them for the next reconciliation.

### Contract facets

`loom.code_contract_facets` holds the contract facts of a namespace's files: the keys
that tie a call in one repository to what another one defines or publishes. Its kinds
are `CONTRACT_FACET_KINDS` in `code/domain/contracts.py`: `http_call` (an HTTP client
call), `idl_def` and `idl_ref` (an IDL definition and a reference to it), and
`pkg_export` and `pkg_import` (a published package and an import from one). The server
side of an HTTP contract is the `http_route` test facet, which stays in
`code_test_facets`. The table has the columns of `code_test_facets` and is kept apart
from it: `code.tests_for` and the closest-test scoring read that table, as a build one
release behind does, and none of them sees a contract kind
([rolling upgrades](rolling-upgrades.md), rule 214).

A Java file's routes come from `java_routes.py`, which gives none from a file whose tree
has a syntax error: each of its skips proves that something is absent, and a partly read
tree cannot show an absence. Every Java file that names a route framework's package or has
such an error takes the rule that lets the test facets ride the symbol stage, so a re-read
that gives its routes up tombstones the routes of the earlier read.

Extraction is `contract_facets(pf, path)` in `code/domain/extract/contract_facets.py`,
regexes over the source with the import bindings read once per file:

- `http_calls.py`: client calls in TypeScript and JavaScript (`fetch`, axios, a known or
  factory-made client, openapi-fetch's upper-case methods), Python (`requests`, `httpx`
  and the sessions a file opens), Go (`net/http`) and Java (calls on a `RestTemplate`,
  `RestOperations`, `WebClient` or `RestClient` the file declares, a URL that is only a
  path read as after an unknown base). `contracts.call_names` gives a call's rows:
  `M /path` (1.0), each placeholder written `{}`, and up to three `~M /tail` suffixes (0.6)
  that meet a server mounted under a prefix; or `^M /path` (0.8) alone when the URL starts
  with a variable base. A receiver that is a client only by its name and the file's imports
  takes 0.9 of each.
- `java_clients.py`: the methods of Java declarative client interfaces (OpenFeign,
  MicroProfile REST Client, Micronaut `@Client`), one `http_call` per method that maps one
  verb and one path, at its annotation's line, read from the tree with
  `java_annotations.py` rather than with regexes. A Spring HTTP interface is not read,
  because a controller can implement one to serve its API. A file whose tree has a syntax
  error gives none, because the base and prefix rules check that an annotation is absent,
  which a partly read tree cannot show; `http_calls.py` reads the same file's receiver
  calls from the text and keeps them.
- `idl_keys.py`: protobuf, Thrift and GraphQL definitions as `idl_def`
  (`proto:<package>.<Name>`, `thrift:<namespace>.<Name>`, `graphql:<Type>` and
  `graphql:<root>.<field>`), and references to them as `idl_ref`: generated-stub
  imports and their messages and clients in TypeScript, Python and Go, gRPC method
  paths written as strings, and GraphQL operations in `.graphql` files and `gql`
  literals. `contracts.idl_names` adds the `~` suffix spellings at 0.7 that let a
  reference whose package is not fully known match.
- `package_keys.py`: a `package.json` with a `name` and no `"private": true`, a
  `pyproject.toml` with a `[project] name`, or a `go.mod` gives one `pkg_export`
  (`npm:<name>`, `pypi:<normalised name>`, `go:<module>`). An import from a
  module that is neither relative nor in the language's standard library (Node's
  builtins included), a first-party module included, gives one `pkg_import` per imported
  name (`<ecosystem>:<package>#<Name>`, 0.9): a named or default import at the import
  line, used or not, and a name read through a TypeScript namespace, a Python module
  alias (`import m as l`) or a Go package at its first use. An unaliased Go import is
  used by the name Go tooling assumes from its path (`pgx` for
  `github.com/jackc/pgx/v5`, `yaml` for `gopkg.in/yaml.v3`).

A file yields at most 200 rows, of which at most 100 `pkg_import`, numbered 1..n per
kind in source order; a name over 200 characters is dropped. Files over 512 KiB,
generated stubs and files under `node_modules`, `vendor` or `dist` yield none. These
limits are constants, not settings: changing one renames or drops stored rows.
`contracts.route_query_keys` and `contracts.package_keys` give the keys a route
handler or an exported symbol is matched under; a stored key never matches a key
derived from another stored key, so a match is always one hop.

The modules are outside the extractor stamp (`NON_EXTRACTOR_MODULES` in
`tests/unit/test_code_extractor_stamp.py`): a stamp heal re-derives only the stages
whose stamp moved and cannot give rows to files that never carried them, so a change to
them reaches stored files through `loom code backfill --contract-facets`.
`chunks_and_facets` in `code/app/index/ingest_chunks.py` returns them apart from the
chunk stage's test facets, and a failure there costs the file only its contract facts.
A round's model prefetch calls the chunk stage alone and computes none.

The per-file key-diff of the test facets, `_reconcile_facets` in
`code/app/index/ingest_reconcile.py`, takes the table it writes. Given a file's contract
facets it keeps a `(kind, name, ordinal)` key on the same line, rewrites a moved one,
writes a new one and tombstones one the parse no longer yields; the folder-inherited
dialect row it keeps among the test facets has no contract counterpart. `ingest_file`
runs that step for every file `is_contract_path` admits, outside the rule that lets the
test facets ride the symbol stage: a file whose last call is removed has the row
tombstoned. A round reads the live contract rows of those files only, one statement per
100 paths (`RoundReads`), and an edges-only round, whose files reconcile no contract
fact, reads none. A file that is not parsed again goes through `tombstone_file` in
`code/app/index/ingest.py`: one deleted at the head, the old path of a rename (git
reports a rename as a delete and an add), and one the denylist now refuses. It
tombstones every live contract row of the path before the file row. Unlike the
caller-guard and declined-site steps, that step is not best effort: a row left live
names a caller at a path that no longer exists, so a failed read or insert fails the
delete, and the next pass deletes the file again.

The table is sorted `(org, namespace, facet_kind, name, path, ordinal)`, so a match by
key is a primary-key range. The reads by path (`code/store/index/contracts.py`, 100
paths a statement) ride the `path` bloom filter under FINAL with exact mode off: `path`
is a sort-key column, so every version of a key carries it and a granule the filter
skips holds no version of a key the read returns. `code_index.purge` deletes the rows
with the namespace.

`loom code backfill --contract-facets` re-ingests every contract file at the commit in
repair mode, then runs an orphan sweep (`_retire_orphan_contracts` in
`server/cli/code_backfill.py`). The sweep reads the paths with live contract rows and
no live `code_files` row (`orphan_contract_paths`, one `GROUP BY path` statement with a
`NOT IN` set of live paths) and tombstones their rows, 100 paths a statement. Those
are the rows of files that a build that does not maintain the table deleted or renamed
([rolling upgrades](rolling-upgrades.md), rule 214). The read skips a path whose newest
row is younger than twice `code_ingest_max_pass_seconds`: the sweep holds no ingest
lease, and a file being ingested writes its contract rows before its file row. A failed
read or batch is counted in the run's `errors` and the index phase still closes.

### Embeddings and vector tables

`code_ingest` embeds new chunks inline, memoized by content hash (`embed_reuse.py`),
with bounded text (`embed_text.py`). With `LOOM_CODE_CONTEXT_DESCRIPTION_ENABLED` (on by
default) a chunk gets a one-line LLM description prepended to its embedded text,
best-effort and budget-gated. A provider failure leaves an `embedding_dim = 0` stub that
`code_embed_recovery` fills, with per-text fallback and poisoning after
`LOOM_CODE_EMBED_MAX_ATTEMPTS`. A key the provider does not accept (a 401 outside the
workload-token bearer mode, or Gemini's 400 for a bad key, from its own API or its
OpenAI-compatible endpoint) charges none of its org's rows an attempt: the pass records
it as a failed leg, and the org's repositories are left out of the scans until the
oldest such refusal is one full-scan interval old
(`LOOM_CODE_EMBED_RECOVERY_FULL_SCAN_SECONDS`, its default when that is 0), so its stubs
do not fill the version-ordered page every pass reads. Every waiting org is then asked
again in one scan from version 0. A 403 stays each text's failure, since a proxy can
answer one text's content that way.
Until `LOOM_CODE_READY_EMBED_COVERAGE` of a namespace's chunks have vectors,
`code.search` answers from its lexical legs and says so.

| Table                                     | Filled by                                          | Use                                                                                                   |
| ----------------------------------------- | -------------------------------------------------- | ----------------------------------------------------------------------------------------------------- |
| `code_summaries`                          | `code_summary` (weekly, off by default)            | File and module cards for `code.map`, gated by an inputs hash, with PageRank from `code_graph_stats`. |
| second-model tables, `code_chunks_prefix` | `LOOM_CODE_VECTOR_TABLES`; `loom code vector-twin` | The vector leg shortlists on the smaller twin and rescores on served vectors (`prefix_twin.py`).      |
| `code_answers`                            | `code.ask`                                         | Answer cache keyed by question embedding; served only if every cited file's hash is current.          |

The answer-cache policy also keys synthesis prompts, output budget and the prose and
chunk-kind ranking settings. Failed retrieval legs, interrupted or refused synthesis,
and unavailable synthesis never produce positive or negative cache entries. A returned
answer discloses these limits with `partial`, `partial_reason` and `note`; `coverage`
is a model self-assessment rather than verified correctness. See
[repository questions](../guides/repository-questions.md) for calibration and mixed
source/documentation retrieval.

An operator entry with an `embed_reuse_from` source also reads that namespace's cached
answers when its own cache misses. The entry is served only when the caller may read the
source, both namespaces share one restriction and one visibility, and every cited and shown
file hashes the same in the branch; a copy is then stored in the branch. A branch added from
the Repositories page takes the namespace it was added from as its vector source
(`code_repos.base_namespace`) and never reads that namespace's cached answers.

Bulk passes leave extra copies per key until a merge. `code/app/index/compaction.py`
runs `OPTIMIZE … FINAL` on the twin tables after a bulk pass. `code_chunks` is compacted
only by `loom code compact --table code_chunks --apply`.

## Compiler tier: SCIP

The compiler tier holds `tier='scip'` symbols and edges. The server never parses
protobuf: a producer converts SCIP output to a versioned JSON delta
(`scripts/scip_harness/scip_to_delta.py`) and `code/app/index/scip_delta.py`
applies it. Per touched file the apply upserts what the delta emits and tombstones the
file's `scip` rows it no longer emits; a deleted file is tombstoned whole. Re-applying a
delta gives the same live set.

| Producer          | Language                | Watermark         | Workers                                                | How it runs                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| ----------------- | ----------------------- | ----------------- | ------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `scip-clang`      | C++                     | `scip_commit`     | `code_scip_full`, `code_scip_delta`, `code_scip_apply` | Changed TUs (and TUs including changed headers, capped) via `run_delta.sh`; `code_scip_full` seeds the tier and re-indexes it weekly.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| `scip-typescript` | TypeScript / JavaScript | `scip_commit_ts`  | `code_scip_ts_delta`                                   | Indexes named projects, or the members of an umbrella root tsconfig (including explicit tsconfig file references), one process per project of their reference closures, each project once; a delta indexes only the projects that contain the window's files unless a shared config or lockfile changed, or a TypeScript file no project contains changed beside one that selects a project; a window whose only changes are TypeScript files outside every project indexes none. A project whose indexer exits with an error leaves the others: its files keep their rows, marked stale. The converter still bounds the output to the TypeScript window. |
| `scip-go`         | Go                      | `scip_commit_go`  | `code_scip_go_delta`                                   | One build per module (`run_go_monorepo_delta.sh`).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `scip-python`     | Python                  | `scip_commit_py`  | `code_scip_py_delta`, `code_scip_apply`                | Per-merge delta (`run_python_delta.sh`); a first run indexes the tree.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `scip-jvm`        | Java, Scala             | `scip_commit_jvm` | `code_scip_apply`                                      | Upload only: `run_jvm_delta.sh` builds each Maven module in a worktree of the indexed commit with scip-java (and the SemanticDB compiler plugin for Scala) and uploads one delta; no worker runs it.                                                                                                                                                                                                                                                                                                                                                                                                                                                      |

`code/domain/index/compiler_tiers.py` (`TIERS`) is the one table of watermark, label
and workers per producer; status handlers and the dashboard read it. A delta worker
compares its watermark with `git_head`, moves the checkout (fetching from the local
mirror, not the network), runs the producer in a subprocess and applies the delta
through the same path `code.scip_ingest` uses. One pass covers every merge since the
watermark.

The JVM tier has no worker: an operator or a CI job runs its harness with a writer token,
and `code_scip_apply` applies the upload. `scip_to_delta.py` writes `delta_version` 3 for
any JVM producer (`scip-jvm`, `scip-java`, `jvm`), which a build that applies versions 1
and 2 only refuses instead of applying it as the C++ tier's. A
delta file that a worker or `loom code scip-full --apply-delta` reads applies as the
reader's own tier, so it stays at versions 1 and 2. The JVM watermark's time is the second
the fast tier reached the commit the build indexed (the delta's `indexed_at`), not the
second the upload applied: a Java or Scala file row is current for the tier when the fast
tier wrote it before that second or at that commit, so a file it rewrote while the build
ran is stale for compiler reads. A JVM batch without `indexed_at` therefore fails before
the apply, with no row written and no watermark moved, and the converter refuses to
upload one.

An external producer such as a CI job can upload a delta in parts with
`code.scip_ingest`; parts are staged in `code_scip_batches` / `code_scip_parts` and
applied by `code_scip_apply`. Every compiler-tier pass takes a per-entry lock file in
`LOOM_CODE_SCIP_LOCK_DIR` and a ClickHouse lease, so a full re-index and a delta never
run on one entry at once. `loom code scip-full` rebuilds
the C++ tier; `loom code scip-delta` runs one delta pass.

Where both tiers hold the same row, reads prefer the compiler row, and every answer
names the tier it read (`scip` or `treesitter`).

Exact code grep answers can carry the caller's readable code-linked lessons for
the matched files. Lessons are read after cached match data, within the request's
remaining deadline. Presence queries and uncovered paths carry none;
`include_lessons=false` skips the read.

`code.enclosing` carries the same file lessons for resolved locations. Repeated
locations share one file read; unresolved locations bring no lessons. The caller's
readable memory namespaces, narrowed-token refusal, timeout and token cap apply
through the shared result enrichment. Resolved symbol names rank matching lessons
after constraints and pins; unresolved names contribute no query terms. Empty
lesson fields stay off the wire.

When several grep hits need implementation source, pass their `path:line`
locations to `code.enclosing` with `include_body=true`. It returns complete
enclosing definitions together. `code.symbol` resolves a named definition or
one location; the batch avoids a separate lookup for every located definition.

`code.read` reads several known line ranges in one request. It uses a local
Git mirror and checks the blob's hash against each indexed file record.
Only files indexed for text search qualify. Projected notebook cells and
reference fixtures with omitted text are unavailable. The response gives
inclusive line numbers for each window and marks unavailable ranges, including
ranges that exceed the request’s source byte limit. On a host without the
mirror every indexed range is unavailable, and `degraded` names
`git_mirror: source_unread` with the reason.

Python SCIP identities use the same placeholder for callables of every
arity. Definition and enclosing-body responses recover the parameter list
from a retained declaration with the matching name. Metadata-only responses
leave the signature empty when the index provides only the placeholder.
The stored identity and call edges keep their existing keys.

Search and grep rank candidate lessons across all selected files by query-term
overlap after constraints and pinned rows. English inflections share stems; equal
matches keep path order, then the listing's confidence and recency order.
The remaining file-lesson reads retain path and listing order.
The ranking uses the existing namespace-scoped candidates. On trunk, uncapped
grep responses focus lessons on the definitions their matches name. Search
focuses a file's lessons when a returned definition has an exact linked lesson.
Whole-file search hits use file-level selection. Grep omits a candidate by scope
only if its link was checked at the same revision as the matched chunks. Matches
outside a named definition also keep candidates with overlapping or unverified
link ranges. Read the broader file history with `memory.for_file`. Before
omitting a lesson by scope, the enrichment checks its live link set for pending
and uncertain links within the request's enrichment deadline. Ranking and
focusing add no model calls.

File and symbol lessons carry complete memory text, including source references.
The internal file listing reads complete values; the pre-edit block keeps its own
read and render limits. A configured `code_result_lessons_tokens` budget leaves out
whole lessons rather than cutting their conditions. Its default of zero is
unlimited. With an explicit symbol request budget, source definitions take precedence;
whole linked lessons fit in the remainder and `lessons_left_out` counts omissions.

`bench/replay_code_lessons.py` compares recorded lesson order with query-aware order
from an evaluation's native memory certificates and grep answers. It retains every
timestamp-tie order that reproduces the recorded answer. Cases whose reads cannot be
reconstructed remain unknown. This offline replay measures lesson order, not solver success.

Python compiler conversion keeps callable and class descriptors distinct from
parameters, type parameters and fields. Call edges require a containing function
span; a reference at module or class scope does not belong to the preceding function.

## The extractor stamp

Content-addressed chunks and hashed symbol ids key on the input, not on the code that
produced the rows, so a chunker fix would never reach an existing row.
`server/code/domain/extract/extractor_stamp.py` closes the gap. It hashes the code tokens of
every extractor module (`logic_tokens`: no comments, blank lines or docstrings, and an
import reduced to the names it binds, so moving a module between packages moves no
stamp) plus the installed versions of the stamped grammars (`STAMPED_GRAMMARS`: the base library, C++,
Python, bash).

The stamp is split two ways so a change re-derives as little as possible:

- **By stage** (`STAGES`: `chunk`, `symbol`, `edge`, `guard`; `STAGE_MODULES`). A
  stage's stamp covers its modules and those of the stages it reads (`STAGE_INPUTS`).

  | Module changed                    | Stages moved                  |
  | --------------------------------- | ----------------------------- |
  | `chunker.py`                      | `chunk`                       |
  | `edges_treesitter.py`             | `edge`, `chunk`, `guard`      |
  | `treesitter.py`, `lang_python.py` | all (`symbol` feeds the rest) |
  | `call_guards.py`                  | `guard`                       |

- **By language family** (`LANGUAGE_FAMILIES`: `python`, `shell`, `typescript`, `cpp`,
  `other`; `MODULE_LANGUAGES`). A Python-only change heals `.py` files and leaves C++
  alone. The TypeScript edge modules (`ts_receivers.py`, `ts_reexports.py`,
  `ts_config.py`, `ts_workspace.py`) move only `typescript`. A stamped module missing
  from `MODULE_LANGUAGES` moves every family.

Each pass compares the running stamps with those in `code_index_state`. A moved stage is
re-derived for every file of that family in every indexed namespace, in paced batches
(`LOOM_CODE_EXTRACTOR_RECHUNK_PER_PASS`, switch `LOOM_CODE_EXTRACTOR_RECHUNK_ENABLED`).
The walk goes in path order, and each file's edges resolve against the name table as its
batch finds it, so when the `symbol` stage moved, a caller that sorts before a definition
the walk adds or removes resolves against the table from before that change. A walk that
re-derived symbols is therefore followed by a second walk of the `edge` and `guard`
stages over the same files, which re-resolves their call sites and declined sites,
writing no chunks and embedding nothing for a file unchanged since its last ingest (one
whose bytes at head differ runs every stage, as in any heal). A walk with no files in its
families completes at once. The stamp and every stage key move only when the
second walk completes, so a stamp that moves again re-plans from the stamps the namespace
last converged on; during the second walk `code.impact` reads the symbols as current,
because the walk's stages no longer name `symbol`. An empty recorded stamp is recorded,
never acted on. So:

- a code change to a module in `EXTRACTOR_MODULES` re-indexes every repository in the
  affected families, which takes hours on a large deployment; comments and docstrings
  can be edited freely;
- those files are excluded from the formatters (`pyproject.toml`), and
  `tests/unit/test_code_extractor_stamp.py` keeps the exclusion list and the module
  inventory in step: a module in `server/code/domain/extract/` in no stage must be
  listed in the test's `NON_EXTRACTOR_MODULES` with its reason;
- change them only when the extraction changes, and expect the re-derive after deploy.

**Lane modules are outside the stamp.** The lane parsers (`lang_typescript.py`,
`lang_rust.py`, `lang_go.py`, `lane_units.py`, …), their grammars and the file-selection
modules (`lang_detect.py`, `denylist.py`) do not move it; the TypeScript edge modules
above are the exception. A lane fix is applied with `loom code backfill --paths-file`
over that language's files.

## Reconciliation

Watermarks say which commits were walked, not whether every row is current.
`code/app/index/reconcile.py` measures drift. A `code_files` row carries `blob_sha`
and `indexed_commit`. One `git ls-tree -r <head>` marks a path stale when its blob
differs and gone when it is absent. Rows without a blob fall back to one
`git diff --name-only` per distinct commit, up to `LOOM_CODE_RECONCILE_MAX_COMMITS`.
The entry's rules, not the row, say what its namespace holds: an indexed path the
scope refuses — a branch a worker of an earlier build bootstrapped under `.loomignore`
before the row's `ignore_file` was readable, a prefix list or ignore file narrowed
since — is tombstoned. Every `code_ingest` pass does that for an entry whose first index
exists, whether or not reconciliation is enabled, from the rules at head and the file rows,
with no commit walk. A scan starts once per `LOOM_CODE_RECONCILE_INTERVAL_SECONDS` after the
last one finished (`retire_scan_done_at`) and reads the rows in ordered pages of `path`, each
`LOOM_CODE_RECONCILE_HEAL_PER_PASS` rows. A pass retires at most that many paths, and checks
its budget before each page and each batch. When the budget runs out, or a batch brings the
pass to that cap or is cut short by it, the retirement stops for this pass: the scan saves
the start of the page it was on in the namespace's state (`retire_scan_after`),
and the next pass resumes there, so a large namespace is covered across passes. A tombstone
that fails is counted in the pass's errors, and the next scan retries its path. A reconcile
that still finds such a row reports it `dropped` and judges it gone with the paths head
lacks, so the heal never re-indexes it. A file refused only as generated stays: ingest keeps
its declarations. A worker of an earlier build that is still running can index a retired path
again, and the next scan of a current worker retires it again.

The hourly check in `code_ingest` (`LOOM_CODE_RECONCILE_ENABLED`,
`LOOM_CODE_RECONCILE_INTERVAL_SECONDS`) re-ingests up to
`LOOM_CODE_RECONCILE_HEAL_PER_PASS` stale paths through `ingest_file`; only new content
is embedded. Queued dependents drain first from the same budget. While paths are stale,
missing or gone, the heal keeps what it owes, up to `LOOM_CODE_RECONCILE_HEAL_RESERVE_SHARE`
(half by default) of the budget, and the drain takes the rest, since the heal's own
dependents refill that queue. By hand: `loom code reconcile --heal`, which re-resolves the dependents of what it
healed the same way. The `loom.code.entries_with_stale_files` gauge counts the entries whose
stale paths outnumber one pass's heal.

## Watermarks and coverage

`code_index_state` (`ReplacingMergeTree(version)`, keyed `(org, namespace, state_key)`)
holds `git_head`, the per-producer SCIP watermarks, the extractor stamps, cursors,
`dependents_pending` and `history_until`, where `git_head` sits in the merged-PR ledger's
clock ([the
bound](../features/code-index/history-and-prs.md#history-stays-inside-the-indexed-head)). A
read that names a change stays inside `git_head`: a ledger read compares `merged_at` with
`history_until` (`_head_bound` in `code/store/index/sql.py`), and a read of the mirror asks
whether the head contains the commit (`history_bound.contains`). The issue and PR mirror
leaves out a PR merged after `history_until`, and the head of an unmerged change (a PR's
`refs/pull/N/head`, or a `head_sha` a caller names) is read only while it is not of a change
merged after the head (`history_bound.placed`). The `as_of` block on every answer is
computed from these rows and the mirror, not from a producer's log. Right after each fetch
the ingest pass counts every watermark's distance to the tip it fetched into the entry's
`tier_lags` row; the fleet tier gauges (`loom.code.tiers_behind` and the counts beside it)
read those rows, with no git call. Per-commit coverage (`code/app/index/commit_coverage.py`)
is one `git merge-base --is-ancestor` per tier on the mirror, never a watermark comparison.
What callers see is in [freshness](../features/code-index/freshness.md).

## PR history, backports and tracker links

| Table                                                  | Writer                                                      | Holds                                                                                              |
| ------------------------------------------------------ | ----------------------------------------------------------- | -------------------------------------------------------------------------------------------------- |
| `code_pr_history`, `code_pr_reviews`, `code_gh_items`  | `code_pr_history` (GitHub or Forgejo REST)                  | Merged PRs with files, review comments, issues. A rate limit or 5xx leaves the cursor unmoved.     |
| `code_context_packs`, `code_review_briefs`             | `code_ingest` at the merge commit, or on demand             | Per-PR context pack and reviewer's brief.                                                          |
| `code_backport_gaps`                                   | `code_backport_gaps` (nightly; needs `code_pr_history`)     | Per backport-labelled trunk PR, one row per release-branch namespace: covered, owed, not affected. |
| `code_test_map`, `code_symbol_stats`, `code_unit_risk` | `code_graph_stats` (weekly), `loom code crossref`           | Test↔source map, symbol fan-in, per-unit risk.                                                     |
| `code_coverage_files`                                  | `code_coverage_import` (daily), `loom code coverage-import` | Per source file, the line ranges a per-test coverage run executed.                                 |
| `qa_link_candidates`                                   | `tracker_links` (daily)                                     | Top merged PRs per recent issue, ranked by BM25F, stack frames in the diff and closing mentions.   |
| `qa_item_embeddings`                                   | `tracker_embed`                                             | Vectors of tracker issues and PRs in the embedding window; keys and filter facts, no text.         |

`code.repo.set_source` links a repository to its trackers, in order; the first is the
primary, whose numbers are the repository's issue and PR numbers. The links are the
`qa_binding` row of `code_index_state` and are read by `(org, namespace)`: a code namespace
name is derived from the repository and branch, so two orgs can hold the same one. The
operator's `LOOM_TRACKER_CODE_NAMESPACE_BINDINGS_JSON` applies only to the operator's own
repositories (`LOOM_CODE_REPOS_JSON` or `LOOM_CODE_REPO`), never to a self-service one
whose name matches a glob. Tracker workers read each namespace through its own source, so
a restricted namespace's rows never land under a standard one. The record contract is in
[tracker record contract](../features/tracker/record-contract.md).

`code.repo.add_branch` writes the new branch's `qa_branch_of` row naming the root
repository (the source, or the source's own root when the source is a branch) when that
root is an operator repository, so a self-service root's branch never starts reading the
map if the operator later configures the root's name. A
registered branch whose root is an operator repository follows that repository's links at
read time, the glob included; a `qa_branch_of` row with no self-service entry beside it is
not followed. A source that is not an operator repository has its own `qa_binding` row
copied to the branch, a cleared one included. An operator source is its own root. Both
rows are written with the source's rows read first and `qa_branch_of` last, so a failure
leaves the branch following nothing.

`code.repo.remove` and `code.repo.remove_all` empty whichever of the two rows holds a
value before the namespace's detached purge. Registering a namespace empties any row a removed one of the same name
left and drops the name from its own process's snapshot, so the new namespace follows
neither. An emptied `qa_binding` reads as cleared until an admin of the tracker links it.
A namespace that had no `qa_binding` row gets none, so the operator's map still reaches an
operator entry configured under the same name. An operator entry configured under a
removed name gets no such cleanup: until the purge runs, it reads the removed namespace's
`qa_binding` row when there is one, the old links after a removal on build N-1 and none
after one on N. Other processes keep the rows they read for up to
`LOOM_CODE_REPOS_REFRESH_SECONDS`.

## Storage

| Table                                                          | Engine and key                                                                                | Notes                                                                                                 |
| -------------------------------------------------------------- | --------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------- |
| `code_files`                                                   | RMT(`version`), `(org, namespace, path)`                                                      | Last parse per path: language, `blob_sha`, `indexed_commit`, `index_error`.                           |
| `code_chunks`                                                  | RMT(`version`), `(org, namespace, embedding_model, path, chunk_id)`                           | Content, `lexemes`, vector. Text indexes: 3-gram on `lower(content)`, tokens on `lexemes`.            |
| `code_symbols`                                                 | RMT(`version`), `(org, namespace, tier, qualified_name, symbol_id)`                           | Definitions with signature, span, doc comment, `scip_symbol`; ngram skip indexes on the name.         |
| `code_symbol_names`, `code_symbol_ids`                         | RMT, filled by `code_symbol_names_mv` / `code_symbol_ids_mv`                                  | The symbols re-keyed by short name and by id.                                                         |
| `code_edges`                                                   | RMT(`version`), `(org, namespace, tier, to_symbol_id, edge_kind, from_symbol_id, path, line)` | Callers are a key range; projections `by_from` (callees) and `by_path`.                               |
| `code_call_sites_unresolved`, `code_caller_guards`             | RMT(`version`)                                                                                | Declined call sites by callee name; guards around each caller's call sites.                           |
| `code_contract_facets`                                         | RMT(`version`), `(org, namespace, facet_kind, name, path, ordinal)`                           | [Contract facts](#contract-facets) per file; a bloom filter on `path`.                                |
| `code_term_freq`, `code_doc_stats`                             | AMT, RMT; filled by `code_term_freq_mv`, `code_doc_stats_mv`                                  | BM25 statistics for the lexical leg.                                                                  |
| `code_term_df`                                                 | MT, `(org, namespace, term)`; replaced whole by `code_term_df_refresh`                        | The same statistics as plain numbers; rebuilt within an hour of a change to those tables.             |
| `code_unit_signal`                                             | `SummingMergeTree((positive, negative))`                                                      | Outcome counters per unit from `code.outcome`.                                                        |
| `code_search_trace`, `code_search_outcome`, `code_search_memo` | MT with 180-day TTL; RMT with 60-minute TTL                                                   | Per-query traces and outcomes; a short-lived memo of served `code.search` responses.                  |
| `code_hook_events`                                             | RMT with 180-day TTL                                                                          | One row per local read or search a code hook checked ([agent-use telemetry](agent-use-telemetry.md)). |
| `code_commit_cache`                                            | RMT(`created_at`), `(org, namespace, key)`, by day, 7-day TTL                                 | Payloads one indexed commit fixes ([per-commit caches](#per-commit-caches)).                          |
| `code_repair_done`                                             | RMT, keyed by namespace, Git head, path and tombstone identity and version                    | Exact tombstones a completed repair wrote. `code.branch.diff` uses them when checking publication.    |

Every column is in the generated [schema reference](../reference/schema.md). A trace or
outcome row records who made the call: its session, client and principal
([agent-use telemetry](agent-use-telemetry.md)).

## Per-commit caches

A code op whose answer one indexed commit fixes keeps it in `CommitCache`
(`server/code/app/commit_cache.py`), so the same call at the same commit does no index
work again, on any replica.

- **Two levels.** The first is a process cache per kind, a `TtlCache` named
  `code.commit.<kind>` that the op's module declares. The second is
  `loom.code_commit_cache`: one row per `(org, namespace, key)`, written with the commit
  it answers. The key is `commit:<kind>:v<version>:<digest of the arguments>`, so a new
  payload version is a new key. An argument JSON cannot encode, such as a set, raises
  `TypeError`: its text would follow each process's hash seed and key the entry
  differently on each replica. A read also filters on the commit, so a row is never
  served for another one. The entry is correct for as long as it exists, and the table's
  7-day TTL only bounds space. A payload over `LOOM_CODE_SEARCH_MEMO_MAX_PAYLOAD_BYTES`
  stays in the process cache. Each caller gets a fresh object parsed from the payload's
  canonical JSON, whether the call built it or found it stored, so a datetime arrives as
  its string and a tuple as a list on both paths.
- **Failure.** A failed read or write of the table costs one rebuild, never the request.
  Concurrent calls in a process that miss its cache for one entry share one table read
  and, on a miss, one build (`get_or_build`), which a caller's cancellation does not
  stop. The build's table write runs in the background, so no caller waits for it. A
  build that noted a degradation, or called `degradations.unkeepable()` because the index
  moved under it, is served with its notes to every caller that waited for it and is not
  stored.
- **Graph stamp.** Graph rows change while `git_head` stays put: a compiler tier lands, or
  a repair rewrites the name table. `graph_stamp(state)`
  (`server/code/domain/index/graph_stamp.py`) digests the index state rows the graph
  answers to: `git_head`, each compiler tier's watermark and the `name_table` row, each
  with its value, detail and time. A payload derived from graph rows puts the stamp in its
  key, reads it again after the build and calls `degradations.unkeepable()` when it moved,
  so the payload is served and not stored.
  `state_generation` would be correct too, but it moves on every ingest pass, so a cache
  keyed by it would rarely hit.
- **Stable head.** `at_stable_head` (`server/code/app/stable_head.py`) builds at the
  indexed head and builds again when the head moved during the build, up to
  `LOOM_CODE_MAP_RENDER_ATTEMPTS` times, then answers a retryable 503 `OVERLOADED`. A
  result is kept by a cache only when its build noted no degradation. `code.map` renders
  through it.
- **Erasure.** The rows hold index-derived text keyed by `(org, namespace)`, no memory or
  session content, and `code_index.purge` deletes them with the namespace.

## Diagrams

`code.diagram` (`server/code/app/diagram/`) answers with one Mermaid flowchart drawn from
index rows. `server/code/domain/diagram.py` builds each kind's graph without I/O, with its
caps, its "N more not shown" node and its summary; `server/code/domain/mermaid.py` renders
and checks the text; `server/code/store/index/diagram.py` holds the module kind's
statements.

- **A checked subset.** The server writes a small part of the flowchart grammar: a
  direction, quoted labels with the characters Mermaid reads as syntax written as
  entities, subgraphs nested at most two deep, three arrow forms and fixed class
  definitions. `check_flowchart` reads every reply against that subset before it is sent,
  so a builder bug answers a 500 instead of text a renderer could misread, and the server
  runs no JavaScript. The dashboard's tests parse each golden under
  `tests/fixtures/code_diagram/` with `mermaid` itself, a test-only devDependency that is
  not in the built bundle.
- **Module.** `module_tree` counts the live indexed files of the scope per directory key
  cut to `depth` levels (`code_files`, at most 5,000 keys, the most files first). A wider
  tree is read a level shallower; at depth 1 the directories past the 5,000 are counted
  in the `more` node. `module_call_edges` groups the live call edges whose call site is
  in the scope per directory key and callee, strongest first, at most 200,000 rows.
  Beside it, `callee_paths` reads the defining file of every callee of the scope's call
  edges in one statement, at most 200,000 rows, the callees an IN subquery: `code_symbols`
  is sorted by name, so a bound list of ids would read most of the namespace once per
  statement. Either read cut at its bound marks the reply `module_edges_capped`. A scope
  of more than 20,000 files reads no edges.
- **Calls.** The walk is code.callers' own (`graph_seeds` and `graph_walk` in
  `server/code/app/symbol/graph.py`): the same resolution, dispatch fold, edge caps and
  coverage envelope, on call edges, one walk per direction asked, run together.
- **Service.** The handler authorizes the repository group (`groups.authorize`) and
  picks the member to highlight as every group read picks the member it leads with
  (`groups.lead_of`): the namespace the request named, which must be a member, and none
  without one. `server/code/app/diagram/service.py` reads every member's index state in
  one statement and folds `contract_edges` (the repository groups architecture) per
  consumer, provider and contract kind, summing the sites of each key. The edge read
  takes up to 20,000 (consumer, provider, kind, key) rows, the size of the provider key
  cap, plus one: a read that returns the extra row notes
  `code_index: contract_edges_capped`, and the reply is served but not kept. Every edge
  is dotted and the reply is a lower bound, with tier `contract` when an edge is drawn
  and `""` for a group with none.
- **Change.** `server/code/app/diagram/change.py` draws a pull request or a diff.
  - The source is resolved before the cache is read and without a graph read: a pull
    request the PR ledger, else the mirror, holds as merged inside the indexed head
    (`merged_pr_facts`), else an open one named by its head and its merge base with the
    branch tip as the mirror holds them (`pr_overlay.open_pr_tips`), else a 404. A merged
    pull request's diff is the one the review brief maps (`review_brief_build.merged_diff`
    and `reversed_on_index`): reversed, so its old side is the merge commit the index
    holds, with each file that changed since the merge moved to where its lines are on the
    indexed head, a test file included (`merged_diff(tests=True)`), since the diagram
    draws test functions, which the brief does not read as subjects. A file whose lines
    cannot be moved is left out of the touch, so its lines land on no other code, and is
    listed in `unplaced` with `drifted_since_merge`. An open pull request is read through
    its overlay, whose post-image edges carry the head's line numbers.
  - Either diff is cut to `code.impact`'s 200,000 characters at a file boundary
    (`pr_overlay.cut_diff`), or inside a first file longer than that before the hunk that
    crosses the cap: a hunk header without its lines reads as changing its whole old
    range, and with no hunk of that file under the cap nothing is read, since its header
    alone reads as changing every definition in it. The source files inside the indexed
    prefixes that the cut leaves out in whole or in part are found as the review brief
    finds them (`review_brief_build.cut_paths`); the summary counts them and `causes`
    holds `diff_cut`.
  - On a miss the touched symbols are `code.impact`'s for the same diff
    (`impact.diff_touch`). The first 40 seed one hop of callers and callees (the walk is
    `_walk_edges`, both directions together); a later touched symbol is drawn, as touched,
    only where a walk reaches it, and the ones none reaches are counted in the `more`
    node. An edge is drawn thick when its call line is among the old-side lines the diff
    rewrites or, for a post-image edge, among the lines it adds; the neighbours on a thick
    edge rank first, so a lower `max_nodes` folds the changed call sites last.
  - `unplaced` names each run of changed lines (a hunk's run of removed and added lines,
    or a hunk sent without its lines) that holds a line `place_lines` placed on no
    definition, once (`diff.unplaced_runs`): a run that replaces lines by its first old
    line, and one that only adds lines by its first new line. A pull request's file whose
    new side `_new_side` read and parsed (`DiffTouch.new_side`, at most 50 files) has its
    added lines placed there. A function whose name the file holds a different number of
    times on each side pairs with no row (`paired_extents`), so a run added in it is named
    even when its removed lines touch it.
  - A `diff` has no new side, nor has a pull request's file past those 50 or not parsed,
    so `place_lines` places none of the lines added there, and a run is left off the list
    when the touched definitions' old extents hold it (`_held`, over the extents
    `_FileSpans` reads): a run that replaces lines when one holds its first old line, so a
    rewritten `def` line is its function's; a run that only adds lines when one holds the
    old line it follows, or ends above it with only blank lines between them as the hunks
    show, unless the first of its lines that is neither blank nor a comment starts at
    column 0 and is no closing bracket (`_new_statement`), a new top-level statement. A
    row carries no column, so this approximates: a column-0 line added inside a multi-line
    string is listed, and a method added after a touched method's last line is held.
    `causes` still name `code.impact`'s `unmapped_changes`: without a new side the touched
    symbols stay a floor.
  - The summary's 300 characters cannot hold every count and lever when every cap is hit
    at once: the counts no other field carries come first (the touched symbols drawn of
    all, the files cut from the diff, the unplaced runs and drifted files, the changed
    files not indexed) and fit together, the levers go in a closing sentence that yields
    first, and a clause past the line yields whole, so only the counts `unplaced`,
    `omitted_nodes`, `omitted_edges` and `truncated` also carry can be left out.
- **Reply size.** `fit_to_reply` measures the whole reply as the transport writes it
  (`units.reply_chars`), with the 32-character `trace_run_id` the handler adds, and the
  text in UTF-16 units. It drops nodes and edges from the end of their keep order by the
  measured overshoot until the reply is at most 48,000 characters and the text at most
  47,600 units. The `more` node alone fits whatever the input.
- **Cache.** A reply is a `CommitCache` entry of kind `diagram` (process cache
  `code.commit.diagram`). Its key holds the arguments the kind reads, with defaults filled,
  the caps and the graph stamp, so a second identical call at the same index state reads
  the index state and at most one cache row, and draws nothing. The handler reads the
  cache before it builds at a stable head and stores the reply only when the build noted
  no degradation and the stamp read after it is unchanged; a stored reply this build
  cannot validate is drawn again. A change diagram's key adds the merge commit, or an
  open pull request's head and merge base, so a push is a miss and a hit loads no
  overlay; a source named while a read degraded (a mirror lookup that failed names a
  merged pull request as an open one) is drawn and not stored. A change drawn from a
  caller's `diff` is session content and never enters the shared cache: it is kept in the
  process cache `code.diagram_diff` for five minutes, keyed by the caller (`label_actor`)
  with a digest of the key, in the web process that drew it: another caller draws it
  again, and so may the same caller when a replica's several web processes serve the
  repeat from another one.
- **Service cache.** A service diagram spans namespaces, so it stays out of
  `CommitCache`, whose rows are keyed by one namespace: a member's erasure would leave its
  edges stored under another member's key. The process cache `code.diagram_service`
  (300 seconds) keys it by the org, the group, the highlighted member, every member's
  graph stamp and the caps, so a member that ingests is a miss. The group is authorized
  on every call before the lookup, so a member that becomes unreadable refuses at once,
  and a reply is stored only when the build noted no degradation and no member's stamp,
  read again after it, moved. Another replica draws the diagram again.

## Scope bundles

`code.read` with `prefix` (`server/code/app/read_bundle.py`) answers with every indexed
file under a directory as one reply within a token budget. `server/code/domain/bundle.py`
plans and fits it without I/O; `server/code/store/index/bundle.py` holds its statements.
`server/code/domain/dir_scope.py` normalizes `prefix` for it and for the module diagram,
so one spelling names the same scope in both ops.

- **Reads.** The live files under the prefix in path order (`code_files FINAL`, at most
  2,001 rows; a larger scope answers with its counts), the declarations of the files in
  one statement per 200 paths, the live call sites of up to 4,000 units in batches of at
  most 800 ids whose ids and definitions (`path:line`) each render within one form field
  (`ch_params.FIELD_BYTES`), a unit's ids in one batch (`caller_counts`, four at a time),
  and the source of the files the plan carries in one `git cat-file --batch`
  (`gitrepo.read_blobs`), at most 8 MB a request. A bundle that fits whole by the
  estimate reads call sites only when the exact pass demotes one of its files: fan-in
  only ranks outlines and bodies.
  The declarations stop at two rows (one per tier) for every outline line the effective
  budget could carry, at 11 characters a line and 4 characters a token: 46,544 rows at
  64,000 tokens. The read grows with the budget, not with the scope. The hand-written
  files' declarations are read first, then those of the files declared without their
  text from the rows left, each in path order, so a generated file never takes a
  hand-written file's rows. The summary names the file the read stopped at; the files
  read after it have no outline: every later file, or, when it stopped in a generated
  file, the generated files after that one. Outlines and units are
  built from the rows in a worker thread, as the plan and the exact pass are. A file
  larger than `code_ingest_max_file_bytes`, and any past 8 MB, is never read whole: the
  read stops at the first blob past that cap, so the plan gives such a file its outline.
  A notebook is not read either: its lines in the index are those of its code cells, not
  of its bytes. Nor is a generated file the index declares without its text
  (`bundle.declared_only`): its row has no chunks, yet has declarations and at least the
  40 characters the chunker keeps a run for. The bundle carries its outline only, in the
  room the other files leave, and reads no fan-in for its units, which hand-written code
  calls from everywhere.
  Every other file with a blob id is read, whatever its chunks: an empty `__init__.py`
  has none and no declarations, and an `x = 1` module is under 40 characters. A
  hand-written file of short declarations between blank lines can have no chunk at 40
  characters or more too, and comes back as its outline. Without a mirror, the bundle
  holds outlines only.
- **Budget.** The default is 16,000 estimated tokens; HTTP and the SDK take up to 64,000,
  filled whole, and the session primer's bundle at most 2,500, what session start can
  carry. Over MCP the budget is capped at 20,000 and filled to 85 %, and
  the effective budget is at most 12,000, so the reply stays under the 48,000 characters
  past which an MCP client may save a result to a file.
- **Cost model.** A whole file costs
  `ceil(size_bytes × 1.08 / rate) + (len(path) + 120) // 4 + 1`, where `rate` is the
  characters per token of the file's extension (`units.CHARS_PER_TOKEN`), 1.08 covers
  JSON escaping and the last term the block's other fields. Count mode sums the same
  formula per child directory in SQL, its extension table and constants passed as
  parameters. A count's `fits` and the bundle's all-whole check reserve the same room for
  the summary, the longest the summary of every file whole runs for the prefix (at least
  450 characters), so they agree on the estimate. The room a bundle keeps for its own
  fields is costed from what a count reads too: the longest summary a scope of that many
  files and tokens can carry with its longest JSON-escaped path, each number at the
  transport's largest budget, and the note a bundle built on that server records first
  (`git_mirror: source_unread` without a mirror), which the count does not carry. So a
  count's `fits` is false whenever a bundle at that budget on that server would be
  refused. The statement also counts the files a bundle does not read whole (no blob id,
  past the cap, a notebook, declared without its text); any one of them makes `fits`
  false, as the bundle is then never every file whole. The count measures the longest
  path in SQL from three RE2 classes over its code points (`bundle.ESCAPES_TO_TWO_RE`,
  `ESCAPES_SHORT_RE`, `ASTRAL_RE`). The exact
  pass measures the escaped text, in which a tab, newline, quote or backslash takes 2
  characters and a non-ASCII character 6, so a file that escapes past 1.08 can still come
  back as an outline when `fits` is true.
- **Plan.** When every readable file fits whole beside the outlines of the files the
  bundle does not read whole, each readable file is `full` and each other file is its
  outline (left out as `unreadable` without one). That check reserves the summary of
  every file whole when every file is readable, else the longest summary the bundle can
  write, and runs before fan-in is read. Otherwise fan-in is read and files are ranked
  by the fan-in of their units: outlines are kept in
  that order, then unit bodies by fan-in, then a file whose whole text costs no more than
  its outline and bodies becomes `full`, and the bodies that still fit are added. Then
  the readable files without an outline (no declarations, as in Markdown, configuration
  or an empty `__init__.py`, or past the outline rows' cap) become `full` while they fit
  the room left, smallest first: such a file is whole or left out. A file declared
  without its text has no units and is planned last: its outline, in path order, while
  it fits the room left, so a generated module takes no room from hand-written outlines
  or bodies. A unit is an outermost function, method or fixture, so a nested body is
  never paid twice. Its fan-in is the live call sites of every symbol id of its
  definition, both tiers. The summary names as the next call only a file the range read
  serves: one with chunks (the range read's
  gate) whose blob was read when the plan asked for it, and none without a mirror. The
  child directory it names has the most tokens left out for the budget; files left out
  as unreadable do not count. It is always narrower than the scope: for a prefix without
  its `/`, such as `lib`, a file under `lib/` counts toward its child of `lib/`.
- **Exact pass.** Once the sources are read, every line's JSON-escaped length (as
  `json.dumps` writes it, ASCII-escaped) is measured once. Escaping is per character, so
  a block's length is a sum of its lines' and no block is serialized while fitting. A
  file block costs its escaped text at the file's rate plus its other fields. Until the
  reply fits its effective tokens and, over MCP, its 48,000 characters, the outline of a
  file declared without its text is left out, else the weakest body goes, else the
  lowest-ranked whole file becomes an outline (left out without one), else the last
  outline is left out. Then the bodies that still fit are added at their exact cost. When
  the pass demotes a file of a bundle planned every file whole, whose escaped text ran
  past the estimate, fan-in is read then, and the plan and the pass run again over the
  texts already read, so the least-called file goes first and its outline carries its
  most-called bodies. The
  rest of the reply is costed with the numbers of the transport's largest budget: the
  longest summary the scope can carry, the `degraded` notes the
  build recorded, what the request adds (its as_of block and the notes recorded before
  the build, rounded up to 250 characters), and 50 tokens for the fields the transport
  adds (`namespace_resolved`, a default-namespace note). A note recorded after the
  refusal check, from a failed fan-in or source read, comes out of the room kept for
  left-out rows. A budget
  without room for those fields is refused, a scope of more than 2,000 files included,
  with the least and the largest `token_budget` of the transport that have room: room in
  tokens grows with the budget, and over MCP room in characters shrinks with it, since
  the left-out rows' room grows. The fields cost the same at every budget of the
  transport, so a budget named is served when it is sent. When no budget of the
  transport has room, the refusal says so and names no budget. A refused request reads
  no declarations. The serialized reply, its `degraded` notes included, is checked
  inside the build, with what the request adds costed at its reserve, so a miss is never
  cached, and again before it is sent; a miss is logged and answers 500, never an
  oversized reply.
- **Cache.** Bundles and counts are `CommitCache` kinds `read_bundle` and `read_count`,
  keyed by the prefix, budget, fill, the request's reserve, the per-file read cap, the
  repository's indexed path prefixes and graph stamp, a count also by whether the server
  holds a mirror, and built at a stable head. The read cap sets which files a bundle
  reads whole, and so a count's `fits`; the indexed prefixes set which files the scope
  holds. A request that ran or waited on a build is traced as built. A bundle request
  that did is held to the `prefix_bundle` latency budget; a count, and any hit, keeps
  `code.read`'s base budget. A bundle without a mirror, with a blob the mirror does not
  hold or with a failed fan-in read is served and not kept, and so is a count without a
  mirror, since the note it costs names the mirror's state, which a clone changes. A
  blob that is not UTF-8 gives its file an outline, and the bundle is kept, since the
  blob id addresses its content.

## Rename plans

`code.rename_plan` (`server/code/app/rename/`, `server/code/domain/rename/`) answers a
rename of one definition as a diff `git apply` takes, at the indexed commit. It writes
nothing but its cache rows; the agent applies the diff.

- **The mirror is the text.** Chunks do not hold every byte of a file, and no table holds
  columns, so the plan reads the files at `as_of` from the replica's mirror: `git grep
-l -F -w` for the files that hold the old name (cached per commit), then `cat-file
--batch-check` for blob ids and sizes and `cat-file --batch` for content, in turn: the
  code candidates, the files a class family or a module set follows, and last the text
  files and notebooks, with the manifests that declare import roots read apart
  (`gitrepo.blob_meta_at`, `read_blobs`). The code files' bytes are capped
  (`bytes_capped`); a file that can only mention the name, or that the plan does not
  parse, takes only the bytes the code reads leave. The index answers what the
  parse is checked against: the other definitions of both names, the edges into them,
  the include edges, a member's class family, and which files it holds at which blob.
  When the search does not answer in time, the index's chunks, edges and declined calls
  choose the files, and the plan cannot be `complete`.
- **Pass A** parses each candidate file with tree-sitter, on one thread per process
  through `bounded_parse`, until a deadline inside the op's budget. It records every
  occurrence of the old and new names (and a member target's owner) with its syntactic
  role, its scope and the variable it resolves to. The file of each subclass in a member
  target's family also records the family's class names, whose bases Pass B reads, and
  is read for them when it does not hold the old name. The facts are cached by blob id
  and names, so a call that runs out of time answers with `parse_deadline` sites, and the
  next call parses only what is left.
- **Module sets.** A module-level target's references in other files are its imports:
  an import that resolves, through the index's import ladders and include edges, to a
  file that defines or re-exports the name binds to the target. The ladder runs as the
  ingest ran it: against the index's live paths, from the roots the manifests and
  `conftest.py` files among them declare (`py_layouts`, the manifests read from the
  mirror at `as_of`). Re-exporting files join the set. The files they import from, and a
  module a receiver reads the name through (for that name and `__getattr__`), are read
  in up to four rounds. For a module-level target, the rounds also read each file whose
  include edges reach a file of the set and whose text at `as_of` holds a star import,
  whether or not it names the old name: the star import would hand it the new name, so it
  is parsed for that name. One `git grep -E` of the Python files at `as_of` finds the
  files with a star import line, and every Python plan at that commit shares its answer. A
  star importer the plan cannot read, a notebook included, is a `star_import` site. When
  the grep fails or does not finish in the build's deadline, every file whose include
  edges reach the set counts as a star importer and the plan is not kept; an include-edge
  read cut at its bound makes the plan `edges_capped`. An import whose module cannot be
  traced is unresolved, never guessed.
- **TypeScript and JavaScript.** One scope walker (`js_scopes`) serves the `typescript`,
  `tsx` and `javascript` grammars. Scope rules and the index bind the plan, not a type
  checker, and structural typing, declaration merging, CommonJS interop and bundler
  resolution lie outside them, so a TypeScript or JavaScript plan is never `complete`: it
  carries the plan cause `scope_only`, whose next step runs the project's type check and
  tests after applying. An occurrence the binder cannot prove is still a site, never an
  edit.
  - **Resolution.** A TypeScript name binds in the type space, the value space or both,
    so an interface and a value of one name are two bindings, and a type reference reads
    only the type space. A JSX tag that starts with a lowercase letter or holds a `-`
    (`<title>`, `<my-title>`), and a namespaced JSX name (`<svg:title>`, `xlink:href`), is
    a string that JSX passes to `createElement`: a mention, never a variable read. Any
    other tag reads its variable, so a new name that starts with a lowercase letter is a
    shadowing conflict at each tag of the target: `<card />` would name an element. Inside
    an enum's body, a read of a name that a body of that enum in the file binds is a
    `rebound_name` site: TypeScript merges the bodies of one enum and reads the merged
    member there (`enum E { A = 1 }`, then `enum E { B = A }`), while the walker binds
    it only in the body that declares it. Namespaces merge further: the bodies of one
    namespace merge whatever spelling its path takes (`namespace A.B`,
    `namespace A { namespace B }`), and an inner namespace reads its outer one's members.
    So inside any named namespace's body, a read of a name that any named namespace's
    body in the file binds is a `rebound_name` site (`namespace A { export const B = 1 }`,
    then `namespace A.C { [B] }`).
    A class member binds through `this` in the class's methods, field initializers
    and static blocks, and through a receiver whose annotation is the class, or a
    `const` constructed from it: a `let` or `var` may be assigned another object later.
    `require`, `exports`, `module.exports` and a dynamic `import()`, the parameter of its
    `.then` callback included, are not bound: their sites are `commonjs_module`, left to
    the agent.
  - **Imports and the module set.** An import resolves through its relative specifier
    and the index's direct include edges (a barrel's forwards are not read). A path alias
    only the ingest resolved names the one include that ends with the specifier's
    segments past the alias head, when no other specifier of the file may name that
    include; an npm scope reads as an alias head too, so several matches, or one another
    specifier may name, leave the import unresolved. An include no specifier of the file
    may name came through an alias whose name does not end like its file
    (`"@env": ["src/environments/environment.ts"]`), so while the file has one, its
    non-relative imports that name no include are unresolved, not a package's.
    A definition's file starts the module set only when its module exports the
    definition under the old name: a declaration no `export` names exports nothing, and
    `export default` exports it as `default`, so an `export *` there hands out another
    module's binding of the name. Otherwise imports of the name through the file are
    unresolved, while the file's own declaration and reads are renamed.
    `export *` and named re-exports join their files to the module set, and `export *`
    binds no local name in its own file. An explicit export beats `export *`, so a
    barrel that exports another binding under the name (`export { Foo } from` a module
    outside the set, `export { X as Foo }`, `export * as Foo`) stays out, and reads
    through it are unresolved. A namespace import (`import * as m`) of a file of the set
    is the one binding whose members (`m.Foo`, `const { Foo } = m`) the plan renames; a
    member read past its own member (`m.ns.Foo`) may be an `export * as` namespace and is
    left to the agent.
  - **Declaration twins.** A JavaScript file and the declaration file beside it (`x.js`
    and `x.d.ts`, `x.mjs` and `x.d.mts`) are twins: one without a declaration of the
    target is lost, and so is a declaration file whose JavaScript twin is lost, since
    its importers run that file. A lost twin keeps what it declares under the old name,
    so each of its occurrences in code is a site.
  - **Proof of another binding.** An occurrence is no use of the target only when scope
    resolution binds it to another declaration or its receiver is proven to be
    something else: `this` in a class's method, or, read by its own name, a variable
    typed by its annotation or a `new`, or an import whose every module is a package's.
    A free name is a site, and so is a member read through any other value: `this` in an
    object literal's method, a parameter, an untyped variable, a namespace import of a
    repository module outside the set (which may hand the set's module out in a way the
    set does not read, as `module.exports = require("./models")` does), an object's
    member, or what any call returns. An object literal's key, method or accessor of the
    name (a mock factory's `{ Foo: jest.fn() }`) and an assignment pattern's `{ Foo }`
    are sites too, and so is every occurrence in a file with an ambient module or an
    augmentation (`declare module "./m" {}`, `declare global {}`), whose declarations
    merge into bindings outside it.
  - **`export *` and shadowing.** For a module-level target, the rounds read each file
    whose include edges reach a file of the set and whose text at `as_of` holds an
    `export *` line (one `git grep -E` of the TypeScript, JavaScript and component files
    per commit), whether or not it names the old name; one the plan cannot read is a
    `star_import` site. The rounds also read the modules the `export *` lines of a
    barrel or a file of the set reach outside the set, through nested barrels. A barrel
    whose other `export *` reaches a package, or a module that defines or exports the
    new name, is a shadowing conflict, and so is a file of the set that keeps edits and
    has an `export *` that does: an explicit export beats `export *`, so its renamed
    export would take over every import of the new name through it. While the index
    defines the new name at module level in a TypeScript, JavaScript or component file
    (`.vue`, `.svelte`, `.astro`, `.mdx`), so is one that reaches a module the plan
    could not read or resolve.
- **Edges check; they do not drive.** For a module-level target, a binding comes from
  scope resolution and the module set; an index edge at the same line that names another
  definition makes the site `ambiguous_binding`. A member target, whose receiver a parse
  cannot type, also takes a site from a strong edge (a compiler-tier edge, or a parser
  edge at high confidence); a weak edge alone leaves the site unresolved.
- **Pass B** classifies each occurrence as an edit, an unresolved site with a cause, or a
  mention (a comment, a string, another file). A target nested in a function is named in
  its definition file alone, so no other file adds a site, parsed or not, and only its
  definition files count against the caps. Its other files give mentions at most: one
  outside the index is parsed for them as the rest are, and one left unread caps them
  (`mentions_capped`). A parse that places it in a class the index does not hold refuses
  the plan. Shadowing is checked on the edited files and on the files that star-import a
  file of the module set: a new name that would capture another binding, or be captured,
  refuses the plan.
- **`complete`** means every edit is backed by a syntactic binding or a strong edge,
  every occurrence of the old name in a candidate file was classified, nothing is
  unresolved, and no plan cause says evidence was cut short. A Python plan can reach it
  without a compiler tier; a TypeScript or JavaScript plan never does (`scope_only`).
- **File atomicity.** A file with a site that cannot be decided as a whole (changed
  locally, not read by the index at `as_of`, not parsed cleanly or in time, not UTF-8,
  too large, a rebound or dynamic scope) keeps none of its edits: a partly renamed file
  neither parses nor resolves.
- **Caching and `plan_id`.** The plan is compact: per file its blob ids and its edits as
  `(line, start column, end column, replacement)`. It is cached through `CommitCache`
  (kind `rename_plan`) under the target's qualified name, the new name, a digest of
  `changed_paths` and the graph stamp, at the indexed commit. A `.pyi` stub and its
  module's definition are one target: the module's definition heads it, and the module's
  class is a member's owner, however the call names it. A plan with `parse_deadline`
  sites, a degraded read or a stamp that moved under the build is served and not kept.
  Pages hold whole files in path order and are rendered from the old blobs read by blob
  id; a rendered file whose blob id is not the plan's answers 503. Every page of one plan
  carries the same `plan_id`, a digest of its commit, target, edits and unresolved sites,
  so a client never joins the pages of two plans. Every page's reply stays within
  `MCP_REPLY_MAX_CHARS`.

## Query patterns

A file-qualified symbol request (`src/module.py:Type.method` or
`src/Type.cpp:Namespace::Type::method`) keeps the filename as a hard constraint.
The exact indexed path takes precedence even when it lacks the requested symbol.
If it is absent, an unanchored relative path with two or more components can match
the complete suffix of one live indexed file in the namespace. A `./` or absolute
path keeps the lookup exact. Both symbol reads use the selected path before ranking
and limiting. The response includes `resolved_by: file_symbol`, the canonical
indexed path, and the stored symbol name and id. The shared resolver applies this
spelling to structural code operations.

Python import spellings use the bounded short-name candidate read after an exact
symbol miss. Read-side matching preserves dotted module scopes and treats a package's
`__init__.py` as implicit. Only Python source rows participate; ambiguous or incomplete
candidate sets decline. The response discloses `resolved_by: python_module` while
retaining stored names and ids. Extraction and its stamp do not change.

Memory code links use the same Python import spellings when resolving named
definitions. A package-level name such as `pkg.json.dumps` can anchor the definition
in `pkg/json/__init__.py`; its stored qualified name remains intact. Constructor
names remain explicit, and ambiguous matches stay unlinked unless the memory's
file scope selects one definition.

| Op                               | Path                          | How                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| -------------------------------- | ----------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `code.search`                    | `code/app/search/pipeline.py` | Routes first (pattern, path, history question), then runs legs under the deadline (`gather.py`): lexical (idf-weighted token count), vector (a scan with no vector index, or twin shortlist), PR history, the definitions the query names (`definitions.py`: the functions of the innermost two frames inside the repository of a pasted Python traceback, read by file and name and each served as the chunk that holds the frame's source line, then the names the rest of the text spells out as code, each one written with its owner and after them the first other name, three definitions in all; for a name the text only calls without a receiver inside a fenced block marked as Python, outside its comments, its string literals and its lines that lead with a dotted name or a path and a colon (the form of a pasted exception or warning line), a method or a nested definition of a Python file is left out, and a definition in another language is read as for any other name; a traceback whose frames name nothing in the index adds no name of its own; in the places those leave, the functions outside test and vendored paths that hold a literal the text marks as code and no identifier rule reads, a token with a hyphen inside written between backticks or quotes or the name of a long option with underscores, found as a whole token by one read through the n-gram index that the leg waits half a second for, and under a request budget no more than half the leg window, a literal that more than three functions hold or whose read runs longer being dropped, the cut counted as `retrieval_work.literal_read_cut` and kept out of every cache (the `code.search` memo, a `code.ask` answer, a `memory.ask` precedent); a frame, name or literal lookup that fails counted as `retrieval_work.definition_leg_failed`, which makes the answer partial (`partial_reason: retrieval unavailable: definition`); the text is the request's `report` when it sends one, the whole of a report it searches with the opening of; when that report pastes a block and the query is past `LOOM_CODE_SEARCH_QUERY_MAX_TOKENS` lexemes, a name the report writes without an owner places no class, struct or Java record, which a bug report names as a noun, and no member function named after one, under every kind prior), fuzzy symbol vote. `fusion.py` fuses by reciprocal rank (k = 60); `rank.py` applies the priors and then serves the named definitions directly after the first unit, at its score; `serve.py` pages into the token budget or abstains. A repeat within the memo window is one read of `code_search_memo`. |
| `code.grep`                      | `code/store/index/grep.py`    | The 3-gram index narrows granules; `position()` or `match()` decides; each hit joins its enclosing unit. `mode=presence` spans up to eight branch namespaces. A default call's first page also runs `code.callers`, `code.coverage_claim` and `code.symbol_history` in-process for its [`lead`](../features/code-index/operations.md#find) block, in the [best-effort lane](clickhouse.md#statement-classes-deadlines-and-traffic-classes).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `code.symbol`                    | `code/app/symbol/`            | A qualified name is a key-prefix read of `code_symbols`; a short name goes through `code_symbol_names`; several definitions rank by `near_paths` or the PR under review. A default call also runs `code.callers`, `code.coverage_claim` and `code.symbol_history` in-process for its [`lead`](../features/code-index/operations.md#find) block, in the [best-effort lane](clickhouse.md#statement-classes-deadlines-and-traffic-classes).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| `code.callers`, `code.impact`    | `code/store/index/edges.py`   | Callers are the `to_symbol_id` range of `code_edges`, compiler rows preferred, with the unresolved count. `code.impact` maps diff hunks to seed symbols and walks outward; an empty walk answers `no_indexed_paths`, `no_seeds_in_hunks` or `no_static_callers`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `code.outline`, `code.enclosing` | —                             | Per-path reads of `code_symbols` and `code_chunks` spans.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| `code.trace`                     | `code/app/symbol/trace.py`    | Reads the frames of the text: qualified `a::b` names, C/C++ `dir/file.cpp:N` locations, and Python frames in the interpreter, notebook and test-runner forms, which `frames` returns as `path:line in function`. A name resolves through the symbol table and a location to the innermost symbol that holds its line. A Python frame resolves to the definition of its function in the file under the longest tail of its printed path, as written or under `src/` or `lib/`; its line chooses only among several definitions of the name. Over `max_frames` a native backtrace keeps its first frames and a Python traceback its last.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |

The lexical text-index gate tokenizes the query with `splitByNonAlpha`, matching the
index tokenizer. The score counts only whole app lexemes and rejects partial matches
from the gate. Underscore-only lexemes use the exact score within the same tenant,
model and path scope because the text index has no token for them.

ClickHouse returns rows that are equal in a sort in the order it read them, which
changes with the parts of the table and the threads of the read. So that the same
request gets the same answer, every ranked read of the search ends its order in keys
that identify the row:

- **Chunks:** the path, the start line and the chunk id, so the earlier lines of a file
  come first. The lexical leg, the definition leg, the chunks a history or card vote
  brings, the exact rescore of a shortlist and `track_path` close their order this way.
- **Pull requests:** the newer merge, then the higher number.
- **Symbols:** the path, the start line and the symbol id after the ranking keys.
- **The vector leg and the card leg:** the statement sorts on the distance alone, the
  one sort the codes-first read takes, and the rows it returns are put in the chunk
  order (the path, for a card) afterwards. Chunks with one text have one vector, so
  equal distances are common. Which of the rows at the read's last distance come back
  is still ClickHouse's choice, as is the shortlist the codes-first read rescores.

Fusion and the stages after it sort stably, so they keep the legs' order among equal
scores.

`retrieval_confidence` says whether the index holds an answer at all. It is the vector
leg's best cosine, read on the embedder's calibrated scale before any prior reorders
the rows (`code/domain/index/search_confidence.py`, `code/app/search/calibrate.py`):

- **The scale.** 0 at the midpoint between the abstain threshold and the cosine of a
  confident hit (`rerank_skip_above` in the namespace's calibration, else in the
  embedder's boot calibration, else `LOOM_LLM_RERANK_SKIP_ABOVE`), 1 at that cosine.
  An absolute cosine is not comparable across embedding models: one scores unrelated
  text 0.2, another 0.7. The boot calibration's probes are prose, so a namespace
  `code.calibrate` has not seeded reads its code on a prose scale: where the model
  scores a right code hit lower than a right prose answer, an answerable search reads
  `medium` or `high`
  ([seed each code namespace](../operations/code-index-operations.md#first-index)).
- **What it separates.** A question the index can answer usually scores near 1, and
  one about another repository or another subject usually scores lower. It is a
  tendency, not a rule: measured on issue prompts with one embedding model, the median
  prompt sent to another repository's index scored 0.30 and about one in five still
  read `low`.
- **What it does not separate.** Among questions the index can answer, a result that
  holds the file to change and one that does not score alike. A high confidence is
  not evidence that the first result is the right one.
- **No cosine.** A search with no vector leg (no embedder, a lexical-only request, a
  failed leg), or one whose vector leg returned no row, reads 0.5, which never bands
  `low`.
- **No scale.** A confident-hit cosine that is not above the abstain threshold leaves
  no range to read a cosine on: a calibration whose question-to-answer cosines fall
  into its distractor range, or, with no calibration,
  `LOOM_MEMORY_SEARCH_ABSTAIN_THRESHOLD` set at or over `LOOM_LLM_RERANK_SKIP_ABOVE`.
  The search reads 0.5 then too, and `calibration_explanation` says so.
- **No results.** An abstain that returns no result reads 0.0.
- **A second vector model.** The scale is the served embedder's. A request's
  `vector_model` with no shortlist ranks on its own cosines, which are read on that
  scale all the same, as its abstention is.
- **No vector leg to read.** An exact symbol match reads a fixed 0.95 and the history
  route 0.5.
- **Not abstention.** Abstention is decided apart from the confidence, on the fused
  list: its top cosine under the abstain threshold (`below_threshold`), or a
  route-aware score (that cosine, its margin over the second hit, route agreement and
  the pool size) under `LOOM_CODE_SEARCH_ABSTAIN_CONFIDENCE_BELOW`
  (`low_calibrated_confidence`).

`retrieval_risk` bands the confidence of a result the search does not abstain on:
`high` below `LOOM_CODE_SEARCH_MEDIUM_RISK_FROM` (0.35), `medium` from it, `low` from
`LOOM_CODE_SEARCH_LOW_RISK_FROM` (0.70). It reads `abstain` when the search abstains.
`route_agreement` is reported beside the confidence and is not part of it.

After relevance ranking, per-file saturation spreads broad search results across
files. It is skipped for an explicit path, a symbol route, test intent, or a
code-shaped identifier named in the query that matches a qualified symbol
component in the relevance window. This keeps related definitions together for
questions about a named identifier. An unmatched identifier does not disable
saturation. Per-symbol deduplication still removes repeated chunks of one definition,
and continuation pages retain the final served order.

A reranker (`rerank` in the request, or `LOOM_CODE_SEARCH_RERANK_DEFAULT`) orders the
units it reads and leaves their scores as they were, so the scores of a reranked page
do not descend. The reply serves those units in the reranker's order, apart from the
named definitions:

- **The personal tie-break** runs before the reranker, on the fused order, and stands
  only for the units the reranker did not order. A swap it made on a reranked page
  reads `user_tiebreak=before_rerank` in `score_explanation`.
- **Named definitions** are served directly after the reranker's first unit, as they
  are after the first unit without a reranker, whether or not the reranker read them.
- **Per-file saturation** spreads only the units after the last one the reranker
  ordered, and counts the files of the units before them. `score_explanation` then
  reads `saturation=<decay>(below_reranked)`, or `saturation=skipped(reranked)` when no
  unit is after it.

History anchors and `sort_by: "fan_in"` apply after the reranker, as they do after
every relevance stage, and saturation leaves every unit up to the last one the
reranker ordered where they put it.

`rerank: "builtin:pick"` is the listwise pick, a reranker for a query that reads as a
bug report: twelve words or more, or the vocabulary of a failure. One call of the
deployment's pick model reads the report, cut at 4,000 characters, against one line for
each of the first 100 distinct units of the ranking (`path:lines symbol — declaration`,
no body), and answers with at most 8 of them, the most likely to change first, and one
word for how sure it is:

- **The picks are served first**, in the model's order. The named definitions are
  placed before the call, so the model reads them as candidates, and the picks go ahead
  of them. Saturation spreads the units after the last pick.
- **`pick_confidence`** in the reply is the model's word: `high` when it is confident
  its first pick is a definition the fix changes, `medium` when one of its picks
  probably is, `low` when probably none is. On `high` or `medium` the coding-agent
  plugins' prompt hook sends at most the first three results, which open with the
  picks, or the first pick alone where only the word admits the answer; it sends
  none on `low`, and a reply with no word as any other answer
  ([the hook's rule](../features/integrations/claude-code.md#model-picked-pointers-for-a-bug-report)).
  The word is of the
  ranking the pick handed on, its first pick first: a reply whose first result is
  another unit (a history anchor, or a request's `exclude_unit_ids`, `min_fan_in` or
  `sort_by: "fan_in"`) carries none, with or without a pick, and neither does a later
  page of a cursor.
- **`pick_cause`** is one sentence that states the cause, beside `high` only. The call
  comes after the page is cut, for a reply that still carries `high` and does not
  abstain: a reply whose word the window dropped, and one that tells its caller not to
  rely on its units, make no call. Neither does a reply whose page carries no pick with
  text among its first three, with or without time left: a short deadline does not mark
  it `partial`.
  A second call of the pick model then reads the
  report and the indexed chunk of each of the first three picks the page carries, and
  answers one sentence that names the definition at fault and why it produces the
  symptom, or the word `NONE` when the code shown does not let it tell. The instruction
  calls the report and the code data and tells the model to follow no direction in
  them. A pick that
  `top_k` or the token budget left off the page is not read. The report is the
  request's text as sent (`report` where the request carries one), and past 6,000
  characters its first 4,000 and its last 2,000. A pick's text is its chunk as the
  index holds it, whole also where the page carries the unit as a card: a function, or
  one part of a long function, which can open with its doc comment or the header of
  the part before it; a class as its skeleton; and no line around it. The three texts
  share 9,000 characters: an equal share each, what a short text leaves goes to the
  longer ones, and a text over its share keeps whole lines from its top and its end.
  The reply carries the answer when it is one line of at most 600 characters, with its
  whitespace collapsed; nothing is cut to fit. An answer of more than one line (a
  preamble, a note or a correction around the sentence) is not served by its first
  line, and neither is `NONE` with words around it. The model reads no fix, so the
  sentence is a candidate to check, as the picks are: where the picks are not the
  place, it can state a cause that is not there. The coding-agent plugins' prompt hook
  prints it under the pointers of a `high` answer, on a line that says a model wrote it
  and nothing checked it. A reply that carries no word carries
  no sentence: a later page of a cursor whose stored ranking is gone is searched again
  with both calls, and served without the word and the sentence. The search does not
  know that page's offset, so such a page can be `partial` for a cause call that was
  skipped or cut, or carry `retrieval_work.cause_failed`, for a sentence it does not
  serve.
- **It is off unless the deployment names a model.** `LOOM_CODE_SEARCH_PICK_MODEL` is
  empty by default, and the request then gets the ranking as it is, as does a query
  that does not read as a bug report and an LLM-free read. The deployment's default
  reranker never names the pick, and a search of several namespaces makes no pick call:
  each namespace is searched as with `rerank: "none"`.
- **A failed call keeps the ranking.** `retrieval_work.pick_failed` is `1` when the call
  failed or its reply was not the object asked for, and that answer is not memoized. A
  reply whose word has no candidate to be about is such a reply: `high` when its first
  number is not on the list, `high` or `medium` when none of its numbers is.
- **So does a call the inference gateway refuses for the caller**, or asks to wait
  ([identity headers](llm-architecture.md#identity-headers)): the gateway refused the
  pick's model and no other call of the search, so the reply carries
  `retrieval_work.pick_failed` and is not memoized. A call held before it is sent fails
  the search, as it fails the search's embedding: an org whose model calls are switched
  off, a switch or an identity that cannot be read, a call that names no customer.
- **A failed cause call keeps the picks.** The reply carries the picks and the word
  with no sentence, `retrieval_work.cause_failed` is `1` and `degraded` names
  `llm: cause_skipped`, when the call failed, the
  inference gateway refused it for the caller or asked it to wait, or its answer was
  empty, more than one line, longer than 600 characters, `NONE` with words around it
  (as a line's first word, or in capitals as its last) or cut by the provider (at the
  output cap, by a content filter or a guardrail, as a refusal). That reply is not
  memoized, as after a failed pick. The note is the first page's: a later page read
  from the stored ranking has no sentence to lose and does not repeat it. The word
  `NONE` alone is the model's answer: that
  reply is memoized. A cause call held before it is sent fails the search, as the
  pick's does.
- **It costs a model call**: about 7,000 input and 250 output tokens for 100 lines, and
  two to three seconds on a provider's smallest model. Under `deadline_ms` the server
  starts it only with 2.6 s of its deadline left, the 2.5 s floor of the search's other
  model calls and 100 ms kept for the page, and cuts one still running 100 ms before
  the deadline. A namespace over its LLM cost cap makes no pick call
  and gets the answer of `rerank: "none"`. A cursor whose stored ranking is gone is
  searched again, with a second pick call.
- **The cause sentence costs a second model call** for a reply that carries `high`: at
  most 6,000 characters of report and 9,000 of code in, at most 150 tokens out (the
  `code_cause` entry of `LOOM_LLM_MAX_TOKENS_OVERRIDES` changes that cap), and the time
  of one more model call. No request field asks for the sentence or declines it: a
  `rerank: "builtin:pick"` reply gets the call when it still carries `high`, does not
  abstain, has a pick with text on its page and has the time. The cost ledger counts
  it under its own stage, `code_cause`, apart from the pick's `code_pick`. Under
  `deadline_ms` the server starts it only with 2.6 s of the deadline left after the
  pick and the page, and cuts one still running 100 ms before the deadline. A reply
  whose cause call was skipped or cut carries the picks and the word with no sentence,
  is `partial` with `cause skipped` or `cause cut at the deadline` in `partial_reason`,
  and is not memoized. A cut leaves no more than the 100 ms the risk annotation and
  the whole-file expansion each need to start, so a reply that would carry them
  usually goes without them too and names each as skipped; a skipped call takes no
  time from them.

The pick was measured on bug reports of public repositories that a model may know.
About three quarters of its gain was on reports where the model could name the changed
function with no index at all, so the gain on private code is unconfirmed.

For a question about the implementation, ranking multiplies the score of a test,
example, fuzzer or benchmark path by 0.35 and the score of a prose file by
`LOOM_CODE_SEARCH_PROSE_PENALTY`: such a file is ranked lower, never dropped. A
generated file is multiplied by `LOOM_CODE_SEARCH_GENERATED_PENALTY` (1.0, off, by
default): a path shape `code.symbol` also ranks last (`*.pb.go`, `*_pb2.py`, `*.gen.ts`,
a `generated/` directory) or a path one of `LOOM_CODE_SEARCH_GENERATED_GLOBS` matches.
The prose and generated-file penalties are off for a search constrained to paths and for
a symbol lookup.

A question asks for tests when it holds a test word (`test`, `pytest`, `fixture`,
`ci`), and for documentation when it holds a documentation word (`docs`, `changelog`,
`tutorial`). Test intent turns off the test-path penalty, the generated-file penalty, the fan-in
prior, the kind prior and per-file saturation, and lets the definition leg return a definition on a
test path; documentation intent turns off the prose penalty. A
question with more lexemes than `LOOM_CODE_SEARCH_QUERY_MAX_TOKENS` is an issue body,
where such a word names where a fault showed: a traceback path, a version listing, a
link. Only its first 16 lexemes are read for intent, which hold the title of a report
or the request a long prompt opens with. They are counted in the question as sent, so a
template's headings before the title are among them. A long prompt that states its
request after that opening is ranked as a report.

With `LOOM_CODE_SEARCH_REPORT_PROSE` on, a report that long is searched by its prose.
The lexical leg keeps the 32 rarest lexemes of a long question, and in a report with a
pasted reproducer those are the reporter's own variable names. The routes, the legs and
the priors then read the text without what it pastes:

- A fenced block, a `{{{ }}}` block, a `<details>` block and an HTML comment, each
  opened at the start of a line, at any indent (under a list item the block is
  indented as the item's text is). A fence is a line that starts with three or more
  backticks or with three tildes, and it closes at a line that starts with the same
  run, at any indent up to three columns past its opener's. A block with no close runs
  to the end of the text. The same characters inside a line are a mention or inline
  code, and are read.
- An indented code line. An indented line directly under a list item, with no blank
  line between, is the item's wrapped text or a nested item, and is read. A removed
  block and a prompt line end no list item: the line under them is still the item's.
- An interpreter prompt line (`>>>`) and the `...` lines under it, at any indent. The
  output under them is read: a report often goes on in prose with no blank line after
  it. In a text with a quote line one or two levels deep, at any indent, a `>>>` line
  is a quote and is read.
- A task-list line, and the heading lines of a text with three or more of them, a
  filled-in form. With fewer, a heading is the title or the request and is read.

The text is the request's `report` when it sends one, read no further than the length
of `query`. The prose replaces the question only when the prose itself has more lexemes
than the cap and asks for tests and for documentation as the question does. A report
that is mostly code is searched as sent, and so is one whose prose opens with another
request than the question: a caller reads what a search asked for from the query it
sent, and keeps the tests and the documents of an answer by it. The definition leg
reads the text as sent: a name or a traceback frame inside the pasted code still gets
its place. When a `report` pastes a block and the query is past the cap, a name written
without an owner places no class, struct or Java record and no member function named
after one (below). A reranker also reads the query as sent.

A search that read the prose says so. `retrieval_work` carries
`query_as_sent_tokens_in`, the lexeme count of the query as sent, and
`score_explanation` reads `query_prose(tokens_as_sent=N)`. The long question trim then
counts the prose: `query_trimmed_tokens_in`, and `tokens_in` in the
`query_trimmed(...)` fragment of `score_explanation`, are the prose's lexemes.

A bug report names a class as a noun (``a `Dataset` with ...``), and the skeleton of a
class does not say where the fault is. In a long request whose `report` pastes a block,
a name the text writes without an owner, in its prose or in a pasted call, places no
class, struct or Java record. This holds under every kind prior, `flat` included, and
whether or not the prose is searched.

- **When.** The request sends as `report` a text that pastes a block (a fenced block, a
  `{{{ }}}` block, a `<details>` block or an HTML comment, each opened at the start of a
  line), and its query is past the cap. A request written in prose alone keeps the class
  it names at any length, as do a shorter request and a text sent as the query alone.
- **Kinds.** The rule reads the kind the parser writes on the symbol: `class`, `struct`
  or `record`. A C, C++ or Rust union is a `struct` symbol, and so are these types of a
  schema file: a proto message, a Thrift struct, union or exception, a GraphQL object or
  input type, a FlatBuffers table or struct. A Python `enum.Enum` subclass and a
  `typing.Protocol` class are `class` symbols, so the rule covers them.
- **Member functions.** A member function that has the name of its type gets no place
  for that name either, in any language: the constructor of a C++ or Java class
  (`Quota::Quota`, `Quota.Quota`), and a Go method named after its struct
  (`func (l *Quota) Quota()`). A C++ constructor defined outside its class is matched
  also where its file writes the class with template arguments (`Quota<T>::Quota`) or
  without its leading namespaces, as after `using namespace` (`Quota::Quota` of
  `DB::Quota`). Any function whose owner is the type's name alone has that last
  spelling, a Python function named after its top-level module (`Quota` in `Quota.py`)
  among them, and loses its place where a type of the name is indexed under no owner or
  behind `::`: a class nested in a Java class, which is joined to it with a dot, drops
  no such function. A function that shares its file and its qualified name with a
  struct, as C allows (`struct stat`, `stat()`), loses its place with the struct. C++
  constructors written any other way keep their place, among them one written through a
  namespace alias, one written without an inner namespace only (`DB::Quota::Quota` of
  `DB::Access::Quota`), one written from the global namespace (`::DB::Quota::Quota`),
  and one of a specialisation whose primary template has no body in the index, where the
  parser names the struct with its argument list (`Hash<int>`) and the word `Hash` finds
  no type.
- **Still placed.** Any other function that has the name keeps its place, whether
  another file defines it or the same file does under another qualified name
  (`Factory::Quota`), and so does a symbol of any other kind that has a chunk of its
  own, such as a constant, a macro, a Rust trait, a Prisma model, or a symbol of kind
  `interface`, `enum` or `type` (for example a type alias, a Go named type or a GraphQL
  scalar). The lookup of the literals a text marks as code does not read the rule:
  function chunks that hold one are still placed, a constructor and a schema type cut as
  a function chunk among them.
- **Owner spellings.** A type spelled with an owner is placed when the owner is what its
  qualified name holds before the type: for example the stem of the defining file in a
  language that names a definition by its file (`quota.QuotaCache` for
  `pkg.quota::QuotaCache` in Python), the package in Go, a namespace in C++
  (`DB::QuotaCache`), whose qualified names hold no file, or an outer class. A Java
  class spelled with its package, and a Python class spelled with an import alias or the
  path of a re-export, place nothing. A type at file scope in C, or outside every
  namespace and class in C++, has no owner to spell.
- **A task that pastes a block.** The rule reads the length of the query and the pasted
  block, not what the text asks, so a task prompt past the cap that pastes a block loses
  the place of a class the prompt writes without an owner. The ranked legs can still
  return the class's skeleton.

Under the `functions_first` kind prior (`LOOM_CODE_SEARCH_KIND_PRIOR`, or `kind_prior`
on a request) a question past the cap is ranked functions first: the fix of a report
most often edits a function, and a class skeleton or a module-level chunk that repeats
the report's words otherwise outscores it by more than a bounded factor takes back.
Only the length is read, so a design question or a task prompt past the cap is ranked
the same way. The default stays `flat`, which ranks every question by its bounded
table: functions first gains places on the first page for a changed function and gives
up reach for a changed class or module-level chunk (see Cost).

- **Order.** Every unit takes the table's score; the factors are those of `flat`. The
  other kinds of a file that holds function chunks (its class skeletons, module-level
  chunks, comment blocks and header) are then moved behind the functions among the
  first 25 units: one factor puts the best of them level with the lowest of those
  functions, never above it. They follow those functions and are served among the
  functions that score below. When the first 25 units hold no function, nothing is
  moved: a first page without one says the answer is not a function. 25 is the largest
  page a request can ask for, so the anchor is the same for every `top_k`.
  `score_explanation` reads `kind_prior=functions_first:moved` when a unit was moved,
  and `kind_prior=functions_first` when none was. Three later stages read those
  scores:
  - The outcome signal. A function it scales down is served after the moved units it
    then scores below. A moved unit that it scales up, by at most 35%, is served ahead
    of the functions it then outscores, the last ones of those 25 units.
  - The personal tie-break. It serves the best moved unit ahead of the function it is
    level with when, of the two, only that unit is in a directory of the caller's
    recent work.
  - Per-file saturation, which sorts by score. It keeps a file's best function ahead
    of the moved units; a file's later function that the decay takes below their score
    is served after them. A moved unit that follows a function of its own file takes
    the decay too.
- **These files keep the table's order.** SQL, a config file (YAML, JSON, TOML, XML,
  INI), a document (Markdown, reStructuredText, MDX, HTML), a style sheet, a Prisma
  schema, a FlatBuffers schema, an Angular component template, a file of Terraform
  values (`.tfvars`), a file with no extension, and a language with no parser (Scala,
  Dart, Elixir, Zig). A unit of such a file has no function of its own file to
  follow, so it stays where the table scores it, among the functions. A namespace
  whose main language has no parser is therefore ranked as for a shorter question. A
  CMake file is among them as a config file, although its functions and macros are
  function chunks: its target outlines are not moved. The path's extension is all that
  is read.
- **Named definitions keep their places.** The skeleton of a class the text names is
  served directly after the first unit, as on every page, when the text spells the class
  with an owner its qualified name holds (above) or the request sends no `report` that
  pastes a block. A class, a struct or a Java record that a `report` with a pasted block
  writes without an owner has no place to keep (above), and its skeleton is ranked like
  the other units of its file (see Cost).
- **A kind word or the name of a file does not change it.** In a pasted report they
  say where the fault showed, so they neither skip the prior nor boost a kind.
- **Unchanged.** These are not ranked functions first:
  - a long question whose opening asks for tests, which skips the prior, or for
    documentation, which keeps the bounded table. Under that table a kind word boosts
    its kind only when the opening holds it;
  - a search with a reranker to call, which orders the first units itself, the
    skeletons among them. The listwise pick is one where it has a call to make: it
    reads the bounded order. The path of a shorter question stays when that call is
    then skipped under a request budget, cut at the deadline or fails open;
  - every question under `flat`, `default` or `structural`, where the name of a file
    skips the prior and a kind word boosts its kind wherever the question holds it.
- **Cost.** A changed class skeleton or module-level chunk of a file that holds function
  chunks, when it scores among the first 25 units, is served after the functions among
  them, unless a definition place holds it. It can leave the first page for a later one,
  which the `cursor` of a continuation serves up to the 100th unit, or leave those 100
  units. A unit that keeps the table's order and scored between the best moved unit and
  the lowest of those functions is served ahead of the moved units it scored below: a
  config or document window can pass a class skeleton that outscored it. The definition
  places hold at most three chunks: the frames of a pasted traceback first, then the
  names spelled as code outside it that have a definition, those written with their
  owner and then the first other one. A module-level chunk has no name to spell. A
  class, a struct or a Java record that a `report` with a pasted block writes without an
  owner has no definition place (above), so a changed skeleton of one is served after
  the functions among the first 25 units, or where the table scores it in a file that
  keeps the table's order (a FlatBuffers `table` or `struct`). Another table serves a
  module-level chunk or a class skeleton where the fusion scored it. Through MCP, whose
  compact tool schema omits `kind_prior`, a deployment set to `functions_first` serves
  either at that place for a shorter question; the `cursor` of a continuation reaches
  either at its moved place on a later page.

### Symbol bodies

Literal hits, rendered-message matches and symbol mentions use the same retained-source
line mapping as definition bodies. Copied doc comments and continuation headers do not
become file lines. Compacted class skeletons cannot establish exact hit coordinates.
Grep and symbol mentions recover their retained raw chunks under the same tenant,
model and path. A summary is replaced only when those chunks cover its span without
gaps or disagreements with already-read source. Recovery shares the grep scan's
character bound and any caller-supplied deadline. Incomplete or failed recovery leaves
grep partial and symbol mentions truncated. A missing hit in that response is not
evidence that the file lacks the text.

Grep continuation pools retain source-mapping and partial-coverage metadata. A
pool with another mapping triggers a disclosed rerun; restart pagination for
complete results because its offset can count synthetic hits. Signed cursor
formats and stored match shapes are unchanged across rolling builds. Readers
that do not use the additive pool metadata can still consume its matches.

A definition body covers every declared source line without conflicting overlaps,
missing lines or skeleton substitutions. Doc-comment copies and continuation headers
are removed from chunk prefixes when placing the retained lines. The read uses live
rows under one served embedding label, scoped to one organization, namespace, path and
line span, with a bounded row count. An unchanged chunk's introduction commit may
differ from its neighbors; it does not establish the current file revision. This read
follows live-row publication and does not provide a snapshot across an indexing pass.
A compiler declaration alone does not establish a larger function body.
Parser coordinates, source chunking and oversized-piece boundaries count LF lines;
other Unicode separators inside a string remain source text. A retained prefix ending
in an ambiguous non-LF separator cannot establish a complete physical line.
Hydration and indexing share provider-free label canonicalization, including explicit
local and fake provider overrides. Hydration constructs no embedder, and missing
provider credentials do not select a fake label's source chunks.

If the retained span cannot be established, exceeds 12,000 characters or needs more
than 400 chunk rows, the definition carries `elided: true`, `granularity: card` and a
ranged `next` read. HTTP and MCP preserve that omission. Enclosing-body lookups omit
unavailable text, and verification cannot use an unread body as negative evidence.
No source text is fetched from a network or fabricated to fill a gap.

### Module facts

A module document is drafted from facts the index already holds, each with the
`path:line` that proves it (`server/code/app/draft_doc_facts.py`; the pure ranking and
rendering are in `server/code/domain/draft_doc.py`). The scope is one file or every
file under a path prefix. Four reads take a range of their table's
`(org, namespace, path)` key (`src_path` for the test map): `files_in_scope` (at most
5,000 files, plus one row to detect a cut), `scope_groups` (a tree's module groups,
leaving out a group with no code file), `facets_in_scope` (entry points, HTTP routes,
commands) and `test_map_in_scope` (in `test_map_for`'s order). A path the index does
not hold is answered with the indexed names at its depth most like it, ranked from the
distinct names under its longest parent that holds any (`live_paths_at_depth`), so a
misspelt directory finds its sibling however many files sort ahead of it. Public
symbols and their non-test fan-in reuse the symbol and stats reads. Call edges count at
confidence 0.8 or above. The callers read (`edges_for_symbols` with `outside`) leaves
out the call sites inside the scope before it keeps five a symbol, so the scope's own
calls never crowd out a caller from outside. The callees read (`callee_site_counts`)
counts the call sites per target in the statement, so its limit drops the least called
targets, never the calls of the files read last. The repository root has no outside, so
it reads neither.
The purpose comes from the scope's `__init__.py` docstring, else the package comment
of a Go file directly in the directory (a subpackage's describes the subpackage), else
the first paragraph of the directory's `README.md`, the one README the index splits
into sections. A failed callers, callees or tests read leaves that section marked
unread and records a `code_index` degradation; the other sections still render.

`verify_index_citations` is the index leg of `code.verify_citations` without its git
and line-reference passes, public so a module document's citations resolve the same way
as a verified answer's.

## Memory links written during a recheck

A recheck pass follows a repository's links from its checked head to its indexed head
under the repository's lease. A writer that links a memory inserts its links under the
same lease, so a pass that starts after the insert reads the new links.

A pass can run before the writer takes the lease and check a head the writer's links
were not built at. The writer then finds the indexed head moved and inserts nothing. It
parks that repository's memories behind the `*` marker, inserts the other repositories
of the batch and moves the queue cursor on. The pending scan, which runs under the
lease, links the parked memories at its own head. A writer that finds the lease held
does the same. No link is stored in a state that waits for a pass, and the read side
trusts a link only when the checked head is the indexed head.

The indexed head and every read a pass makes of the links run under
`sequential_reads()`, so the pass sees a head another replica indexed and a link another
replica inserted under the lease. That holds when state writes are visible to a
sequential read, which `loom doctor` checks through `select_sequential_consistency`.

A build without the lease, such as the previous build during a rolling upgrade, can
insert a link built at an older commit after a pass read the table, however long its
insert takes. Each link row has a `covered` flag. A writer that holds the lease inserts
its links covered, because the pass that follows sees them. A recheck writes every link
it moves or finds unchanged covered. A row from the previous build is not covered.

The catch-up (`anchor_follow.catch_up`) rechecks every live link that is not covered and
not checked at the head, from its own checked commit, and writes it covered. It reads a
page of `memory_code_links_batch` links in key order per pass and keeps its place in the
`seen/` cursor, which it clears after the last page. A lost link keeps its commit and is
rechecked once. A link on a file that does not parse stays uncovered and is retried.

The read side trusts a link only if it is checked at the checked head or covered at a
commit in the checked head's history. Any other row, such as a late insert from the
previous build or a covered row from a tip the branch was rewound past, reads as unknown
until the next pass covers it. The checkpoint and the links are read together under
`sequential_reads()`, so a lagging replica cannot show an old link against a newer
checkpoint.

A covered link at an older commit needs one `git merge-base --is-ancestor` to prove that
commit is on the checkpoint's history. A read runs those checks only for a memory that
could still serve positive guidance: a fresh or moved state, a checkpoint that is the
indexed head, and no link owed a path recheck. If any link of a memory fails that, none of
its links is checked. One request checks at most 8 distinct (repository, commit) pairs,
four at a time, under one 0.1 second deadline, inside the 0.2 second budget search gives
guidance. A pair over the cap is never started, and a running pair is cancelled at the
deadline. Both read as unknown, so a slow mirror never turns a link positive and never
costs the memories that were checked at the head. The indexed head is read again after the
ancestry checks, and a namespace whose head moved meanwhile reads as unknown.

## The code hook

The coding-agent plugins run one code hook, `hooks/loom-code-shunt.mjs` (under OpenCode,
`opencode/plugin.mjs`), before a read or a search. It refuses a call only with the index's answer, and only for files unchanged
since the indexed commit: by default, a whole-file read of a file over 800 lines with the
file's declarations, and a one-file grep for a symbol with its definition. With `LOOM_SHUNT_READ_CAP` set, a ranged read longer than the cap is refused
with the declarations in its span, at most twice per file per session. Every other code read
or search runs (a one-file grep that asks for lines runs as a content grep); a GitHub issue
search is answered apart (below).

The hook is one policy and a thin adapter per client:

- The entry names the client as every hook does (`hookClient` in `lib/hook-client.mjs`:
  the argument after the event, as in `PreToolUse codex`, else `LOOM_CLIENT`; with none
  named, or one with no adapter, Claude Code), arms its deadline, then imports that
  client's adapter and hands the policy the adapter's call. Its static imports reach only
  Node's built-in modules, so a failed import, a throw or a hang in the adapter or the
  policy prints the client's allow output and exits 0.
- An adapter (`lib/adapters/<client>.mjs`) knows its client's shapes. `parse` turns the
  payload into a call: a read, a grep or a shell command, with the session, the tool
  call and the directory; under Claude Code and Codex also a call of the Loom
  rename-plan tool (`rename_plan`). `reply` turns the verdict into the client's
  output. Its allow output comes from `lib/allow-output.mjs`, the one place an allow
  literal is written.
  The Claude Code adapter also holds the helpers the other adapters import (`field`,
  `record`, `toolInput`, `sessionOf`, `loomTool`, `hookOutput`, `answerToolOp`,
  `isRenamePlan`).
- The policy (`lib/code-policy.mjs`) applies the rules of `lib/code-shunt.mjs` and returns
  a verdict: allow, deny with the refusal text, or rewrite with a new tool input. Each
  read or search it judged is one event of the server's `CodeHookEvent` shape:
  `answered`, `ran_locally` or `no_full_answer` with its reason, or `observed`. A
  GitHub issue search is judged apart (`lib/tracker-shunt.mjs`) and records no event.
  So is a rename plan (`fillRenamePlan`): its `changed_paths` become the sorted union of
  the caller's list and the files the checkout changed since the indexed commit (the
  committed part the hook keeps, and `git status` with untracked files), so the plan
  never edits a file that differs locally. A call that names no namespace also gets the
  checkout's org and namespace. The server fills an absent namespace from the code scope
  of the checkout the MCP connection was opened in (the plugins' own entries send it),
  else from the deployment's default repository; the filler names the call's own
  checkout, so the plan and its changed files are of one repository. The reply is
  `permissionDecision: "allow"` with `updatedInput`, since `code.rename_plan` is a read
  that edits nothing: Codex 0.177.3 was recorded applying the input to the MCP call with
  that decision and ignoring it without one. A plan for another repository, a checkout
  whose changes cannot be told, a hook turned off, a list over the op's 5,000 paths, a
  caller's `changed_paths` that is not a list of strings (the input model refuses it)
  and a list holding a path the op refuses (`changed_paths()` in
  `server/code/app/rename/handler.py`, which refuses the whole call) run as sent.
- The spool (`lib/code-events.mjs`) keeps the events before the verdict returns, and a
  detached flusher posts them to `code.hook_events` (below).

The code hook bundle (below) also carries adapters for Cursor (Grok Build), GitHub Copilot
CLI, Gemini CLI and OpenCode, whose hook `loom install` installs (below). Each client
starts the hook and reads its verdict its own way:

| Client              | Started as                                                                                    | Refusal in                                                        | Allow output     | Shell segments    | Events posted by   |
| ------------------- | --------------------------------------------------------------------------------------------- | ----------------------------------------------------------------- | ---------------- | ----------------- | ------------------ |
| Claude Code         | `PreToolUse`, from the plugin's `hooks.json`                                                  | `permissionDecisionReason` of a `deny`                            | none             | `Bash:<program>`  | a detached flusher |
| Codex               | `PreToolUse codex`, from the Codex plugin's `hooks.json`                                      | `permissionDecisionReason` of a `deny`                            | none             | `Bash:<program>`  | a detached flusher |
| Cursor (Grok Build) | `PreToolUse cursor` before the tools its hook entry matches, `SessionEnd cursor` at its end   | `user_message` and `agent_message`                                | `{}`             | `Shell:<program>` | a detached flusher |
| GitHub Copilot CLI  | `PreToolUse copilot` before the tools its hook entry matches, `SessionEnd copilot` at its end | `permissionDecisionReason`                                        | `{}`             | `Bash:<program>`  | a detached flusher |
| Gemini CLI          | `PreToolUse gemini` at `BeforeTool`, `SessionEnd gemini` at its end                           | `{"decision":"deny","reason":...}`, the one JSON object on stdout | `{}`             | `Shell:<program>` | a detached flusher |
| OpenCode            | `opencode/plugin.mjs` in OpenCode's process, at `execute.before`                              | the error the hook throws, the call's result                      | the hook returns | `Shell:<program>` | OpenCode's process |

Which calls each client refuses or only observes:
[Clients with a code hook](../features/code-index/agent-use.md#clients-with-a-code-hook).

`loom install --client <client>` installs the hook of these four clients
(`server/cli/install_hooks.py`). It copies the bundle to `~/.loom/code-hook/<version>/`
through a temporary directory and a rename, so no hook runs a half-copied bundle, writes
the server URL and token to `~/.loom/config.json`, which the hook reads, and points the
client's hook configuration at that copy: entries merged into Cursor's
`~/.cursor/hooks.json` and Gemini CLI's `settings.json`, a file of its own in Copilot CLI's
hooks directory, and a plugin directory of its own for OpenCode. The entries are shell
command lines naming an absolute Node 18 or newer binary and the bundle, so the hook
installs on macOS and Linux only. An entry is Loom's when it names a path under
`~/.loom/code-hook/<version>/` (`_OURS`): install replaces such entries, which moves them
to a new version, `--remove` deletes exactly those, and a bundle version no configuration
names is deleted. Install also adds `X-Loom-Client: <client>` to the client's MCP entry,
and `--remove` deletes only an entry that carries it, since no other writer adds it.

Cursor blocks a call whose hook output does not match its schema, so
`HookClient.allow_verified` (`server/code/domain/clients.py`) gates a client's entries:
install writes none for a client whose allow output no recorded session has confirmed.
For Cursor, recorded Grok Build sessions did: in 3.34.14, Cursor ran `Shell`, `Grep` and
`Read` calls whose `preToolUse` hook printed `CURSOR_ALLOW` (`{}`), and its payloads
carried a `Grep`'s path as `file_path`. In 3.34.23, with the Allowlist run mode and a
command off the allowlist, Cursor still asked the person before it ran a `Shell` call the
hook let run with `{}`: an allow that names no permission leaves the run mode deciding.
Neither session showed a refusal reaching the model or a call of a Loom MCP tool, so
Cursor's `refusal_verified` and `tool_follow_verified` are false. Before it writes the
hook's entries to `hooks.json`, install runs the installed hook on an allowed `Shell`
payload with the recorded fields, and writes them only when the hook exits 0 printing
exactly the bundle's `CURSOR_ALLOW`. When that step fails (no Node 18, or a failed
self-test), a no to record-sessions still takes a stored transcript capture out of
`hooks.json`: the entries that name the capture wrapper (`_CAPTURE`) go, the file's other
entries stay. Every Cursor payload also carries the person's `user_email`, which the
adapter never reads, so the hook neither records nor sends it.

The repository-root packages (`.cursor-plugin/`, `plugin.json`, `gemini-extension.json`)
carry no hooks. A root `hooks/hooks.json` would be the default hooks path of a Cursor
plugin, a Gemini CLI extension and an Agent Plugins package alike, in three formats; a
marketplace install writes no token or server URL for the hook to read; and a static
manifest cannot check for Node, without which Copilot CLI denies the call and Cursor gets
no valid output. `tests/unit/test_cursor_plugin.py` keeps a `hooks/` directory and a
`hooks` field out of the root packages.

- A call the client may not show a refusal of (the adapter's `enforce: false`) is never
  refused: where the rules would refuse it, it runs as `observed`, `refusal_unverified`,
  and the index is not asked. Cursor leaves a `Read`'s line range out of the payload, so
  a ranged read would be judged as a whole-file one; Copilot CLI does not document the
  arguments of `view`, `grep` and `rg`.
- A shell command is refused only where the payload names the directory it runs in.
  Cursor runs a `Shell` command in `tool_input.cwd`, a relative one under the workspace
  root, and one with no `cwd` where the conversation's shell stands, which an earlier
  `cd` moves: that one is only observed. Grok Build 3.34.23 sends an empty `cwd` for a
  `Shell` call a background subagent runs (Multitask Mode). Copilot CLI's `cwd` is the
  session's directory, where a `bash` call with no `shellId` starts a new shell; a call
  that names a `shellId` runs in that earlier shell and is only observed.
- A call that lacks the field it is judged by (a path, a pattern, a command, Cursor's
  directory) is not judged, and neither is a read of a directory or of a missing path.
- Cursor's hook reference lists `permission` as the one required `preToolUse` output and
  says output its schema rejects blocks the call. Its allow output is `{}`, which names
  no permission, where `{"permission":"allow"}` would grant one past the user's own
  rules. In recorded sessions Cursor ran `Shell`, `Grep` and `Read` calls with it (Grok
  Build 3.34.14), and still asked before a `Shell` command the Allowlist run mode does
  not allow (Grok Build 3.34.23).
- Copilot CLI denies a call whose hook exits non-zero, which the entry never does.
- A call a Copilot CLI program makes (`run_program`) is judged like any other call, since
  no recorded payload shows how Copilot CLI marks one, and a refusal of one reaches the
  program, not the model.
- The payloads of Copilot CLI and Gemini CLI name no call, so the call's id is a digest
  of the session, the time, the tool and its arguments.
- Only the Loom plugins (Claude Code, Codex) answer a GitHub issue search from the
  tracker.

Gemini CLI's `SessionEnd` posts the session's spool while the code plane runs and the
session is on the record, as the capture hook's does under the plugins. Gemini CLI 0.73.0
gives the model a denied call's reason, whole, as the call's error after
`Tool execution blocked: `, and OpenCode 2.5.1 gives it the thrown error's message as the
call's result (`tests/fixtures/hook-clients/<client>/refusal.json`, recorded).

OpenCode loads the plugin in its own process, so a failure there must not end OpenCode or
hold a call: the hook throws only a refusal, and a policy that fails to load registers no
hook. As the entry does, it judges and records no call of a session off the record. It
never starts OpenCode's binary, which is `process.execPath` there: the spool posts in
OpenCode's process (below), and an agent signed in by its workload token
(`LOOM_CLIENT_ID`) exchanges it for a Loom token in that process, one exchange at a time,
which no call waits for: a call uses the token saved when it starts, so an agent's first
call, with none saved yet, runs unjudged. OpenCode's process lasts as long as OpenCode, so
the hook reads `~/.loom/config.json` there at every call, where a hook's process reads it
once: a token, URL or scope saved while OpenCode runs serves the next call. Calls are
judged one at a time, each
once the judge before it has finished (`lib/loom-client.mjs` keeps the call a request
belongs to in module state), and none waits past the entry's deadline: a call the policy
has not judged by then runs. The policy's own deadline is 150 ms earlier: a call whose turn
comes after it runs unjudged, and an answer the policy has only after it, which a stall of
OpenCode's event loop can cause, lets the call run and is recorded as `index_timeout`. It
is not kept, since the call may already have run, and the denial budget it spent is given
back, since the model saw no refusal. Git runs synchronously and holds OpenCode's
event loop while it runs. OpenCode runs a subagent in a child session, and the
subagent's calls reach the same hook under the child's session id, so each is judged, and
its budgets counted, under that session. OpenCode serves an MCP server's tools through
Code Mode unless the server's entry sets `codemode: false`: the model calls a Loom tool as
`tools.loom.<tool>` in its `execute` tool, the call reaches the hook as `loom_<tool>`
marked `codemode`, and a refusal names the tool by that path (wrong for a server added
under another key or listed directly). OpenCode 2.5.1 serves no built-in tool to a Code
Mode program; a read, grep or shell call marked `codemode` would be only observed, as
`observed` with `refusal_unverified`, and ask the index nothing, since a refusal would
reach the program, not the model. The payloads in `tests/fixtures/hook-payloads/opencode/`
and `tests/fixtures/hook-payloads/gemini/`, and Codex's Loom tool calls
(`tests/fixtures/hook-payloads/codex/mcp-symbol.json` and `mcp-rename-plan.json`), were
recorded from the clients' own sessions. Cursor's `Shell`, `Grep` and `Read` payloads
(`tests/fixtures/hook-payloads/cursor/`) carry the fields recorded sessions sent, with the
tests' own values; `shell-no-cwd.json` has the shape of a background subagent's `Shell`
call in Grok Build 3.34.23.

### Hook events

An event names the tool, the path and lines, the search pattern (redacted, then cut to
256 characters), the tokens the call let into the context and the answer's, the answer's
op, tool and trace, the indexed and base commits, and what it follows. The tokens are the
file's bytes divided by four, or the share of them a ranged read's span covers (for a file
over 4 MiB, whose lines the hook does not count, so that its end is unknown: every line
the span asks for, a `tail -n N`'s included, at the mean line length of the file's first
64 KiB, and at most the whole file), cut to what the client shows of one call: each
adapter's `READ_CAPS` (Claude Code: a `Read` to 25,000 tokens, a whole `Read` of a file
over 256 KB, which Claude Code refuses, to 100, and a `Bash` output to 30,000
characters; Codex, Cursor and Copilot CLI document no cap; Gemini CLI: a `read_file` to
its first 2,000 lines; OpenCode: a `read`, and a shell command's output, which it cuts to
its first and last lines, to 2,000 lines and 50 KiB, as recorded in
`tests/fixtures/hook-clients/opencode/shell-output.json`).

A call after an answer of the same session follows it, in this order:

| Row | Call                                                                                                                                   | Event                                                 |
| --- | -------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------- |
| 1   | the identical call again                                                                                                               | `ran_locally`, `repeat_allowed`, follow `re_ran`      |
| 2   | a whole read of the answered file, or a grep for the answered symbol                                                                   | `ran_locally`, `repeat_allowed`, `worked_around`      |
| 3   | a ranged read inside the answer's lines (20 lines of slack, gaps of up to 20 joined)                                                   | its own decision, follow `followed`                   |
| 4   | a read of a path a Loom code tool's answer returned (the capture hook's stash)                                                         | its own decision, `followed` with that answer's trace |
| 5   | a grep after a Loom code tool's answer that abstained or returned no path                                                              | its own decision, `fell_back` with that trace         |
| 6   | under Codex, Cursor, Copilot CLI, Gemini CLI or OpenCode, a call of the `loom_code_symbol` or `loom_code_callers` tool an answer named | `observed`, `tool_follow`, `followed`                 |

A call of a file that may differ from the indexed commit follows nothing. The MCP calls of
Codex, Cursor, Copilot CLI, Gemini CLI and OpenCode carry no session, so the server cannot
tie them to the hook's answer: row 6 is the hook's own record of a call of those two
tools.

The spool is one owner-only JSON-lines file per server, token (hashed), repository and
session in `$TMPDIR`, named `loom-code-events-<hash>.events.jsonl`: the second extension
keeps it, and its claims, out of every plugin's day-old state sweep, an older plugin's
included, while its lines wait for a server that may not take them yet. A spool is flushed
at 20 lines, a minute after its last post, at Stop and SessionEnd (the capture hook; under
Cursor, Copilot CLI and Gemini CLI, the code hook started at the session's end) unless
the session is off the record, and once it has been idle ten minutes (any judged call or
SessionStart, at most once per ten minutes). A flush renames the spool to a claim, so of
two flushers one posts a line, and starts `hooks/loom-code-events-flush.mjs`
detached with the hook's environment and client, so the hook waits on no request and the
flusher posts to the server the hook resolved. Under OpenCode, whose `process.execPath`
starts OpenCode, not Node, the plugin posts the claims in OpenCode's process instead
(`startInlineFlush`), one flush at a time, only while the code plane runs, naming no
call, as the detached flusher does, and never awaited by a judged call: the spools it
wrote are flushed when due each minute, and all of them when OpenCode disposes the plugin
or its process runs out of work, each time in one flush. Every post of those flushes waits
at most 2 s (`INLINE_POST_TIMEOUT_MS`), and OpenCode's exit waits for that flush and for
any flush still running, so it waits at most 2 s per flush post. A line leaves the spool
only once the server stored or refused it:

| Answer of `code.hook_events` | The chunk                                                                                          |
| ---------------------------- | -------------------------------------------------------------------------------------------------- |
| 2xx, or another 4xx          | done                                                                                               |
| 404                          | back to its spool; nothing is posted to that server for an hour (a server of the previous release) |
| 401, 403                     | back to its spool, posted only under the token that judged it                                      |
| none, 408, 429, 5xx          | kept unchanged in a retry file, which the next flush posts first: the server may have stored it    |

Lines are posted in chunks of 200 per scope, and a line older than seven days is dropped.
Posting a chunk again unchanged lets the server drop what it already stored. A flush
takes each retry file by a rename, as it takes a spool, oldest first, and once a post
fails (no answer, 408, 429 or 5xx) or answers 404 it posts nothing more: the rest of its
claims go back to their spools, so an outage costs one post and at most one new retry file
per flush. A spool keeps its newest 2,000 lines, and a user's retry files at most 2,000
lines together, dropping the oldest files, so a server that never answers costs bounded
files.

The hook runs on its own too: `scripts/codegen/agent_plugin_sync.py` writes
`integrations/code-hook/`, the closure of the entry's, the flusher's, the OpenCode
module's, the agent token renewal script's (`bin/loom-agent-token.mjs`, which a hook
starts rather than imports) and the checkout check's (`bin/loom-code-check.mjs`, which
`loom doctor --client` runs) imports with Cursor's session-capture script
(`integrations/cursor/cursor-session-hook.sh`) and a `code-hook.json` that carries the
plugin's version, and the wheel ships it.

The host decides which calls start the hook. Codex starts it before every read, search and
shell command, Gemini CLI before every `read_file`, `grep_search` and `run_shell_command`
and before a call of the Loom tool an answer named, and OpenCode before every tool call.
Claude Code starts it before `Read` and `Grep`, and before a shell command one of whose
parts runs `cat`, `bat`, `less`, `more`, `nl`, `tac`, `head`, `tail`, `sed`,
`grep`, `rg` or `gh`: the plugin's `hooks/hooks.json` holds one handler per program, each
the same command under a one-word `if` (`Bash(cat *)`), and any other shell command starts
no process. The words stay single because a rule that names more than the program, such
as `Bash(git grep *)`, also matches every command holding `$()` or backticks.
So only Codex refuses a `git grep` or `awk` slice: under Claude Code one starts the hook
only beside a listed program (`git grep -n Foo a.py | head -5`), and is then counted as a
part of a command of several parts, which is never refused. Two consequences follow:

- One call can start several handlers: a command that runs two of the programs starts two,
  and one the host cannot split into parts (a `case` block, a process substitution, a
  heredoc with a redirect) starts all twelve, since the host then skips the `if`. Before it
  judges, the entry creates
  `tmpStatePath("code-call", session + "|" + tool_use_id, {ext: ".claim"})` with flag
  `wx`; the process whose create fails with `EEXIST` prints the allow output and exits, so
  each call is judged, answered and recorded once. Any other failure judges, since judging
  twice is safe. The 24-hour state sweep removes old claims.
- Under Claude Code a shell command with no read, search or issue search in it ends before
  the policy loads, with no git call or request, and so does one with no read or search
  under Gemini CLI. OpenCode's plugin, whose policy is already loaded, lets such a command
  run unjudged. Gemini CLI's and OpenCode's own reads and searches renew the repository
  lookup.
  Codex's shell commands still go through the policy, which renews a repository lookup ten
  minutes old.

Each handler has a 5 s timeout, after which the host runs the call. The entry ends within
4 s, and the OpenCode plugin gives each call the same 4 s. A repository lookup the cache cannot answer gives `code.repos` 2 s, or
`LOOM_SHUNT_RESOLVE_TIMEOUT_MS` when that is lower; its later requests get half a second
each at least, and a lookup another process holds is waited for first, so a lookup can hold
the call about 3 s. One that does not answer is cached as unresolved for a minute with the
bound it had (`boundMs`), and a hook whose bound is longer, such as the prompt hook or
the blast radius, does not take that entry and asks itself (`standsFor` in
`lib/repo-scope.mjs`).

### Which files the hook answers

The hook answers from the index only for a file whose working-tree content is its content
at the indexed commit `asOf`. It takes a base commit `B` that both the checkout and the
server's mirror hold, and treats a file as local when any of these holds:

- it is in `diff(B, HEAD)`, the commits on this checkout since `B` (read locally);
- it is in `diff(B, asOf)`, the changes on the indexed side since `B` (read from the
  server, or locally when `B` is `asOf`);
- `git status --porcelain --ignored=matching -- <file>` is not empty: staged, unstaged,
  untracked or ignored.

A file in none of the three is unchanged: its status is empty, so its working-tree content
is its content at `HEAD`; it is not in `diff(B, HEAD)`, so that is its content at `B`; it
is not in `diff(B, asOf)`, so that is its content at `asOf`. Neither ancestry nor branch
layout enters the argument, so it holds for any `B` both sides can diff. Diffs use
`--no-renames`, so a renamed file is local under both names, and an ignored file runs as
`untracked` because the index does not hold it.

The base comes from one of three cases (`localChanges` in `lib/code-policy.mjs`):

| Case                                                                                 | `B`                                                                                                                                                                                                        | `diff(B, asOf)`                                 | Mode                                                                 |
| ------------------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------- | -------------------------------------------------------------------- |
| The checkout holds `asOf` (`git cat-file -e`)                                        | `asOf`                                                                                                                                                                                                     | empty                                           | `local`                                                              |
| It does not: behind the index, a shallow clone, an unfetched branch                  | `git merge-base HEAD <ref>`, where `<ref>` is the indexed branch on the remote the entry matched through, on `origin` or on `upstream`, else that remote's or `origin`'s `HEAD`; `HEAD` when there is none | `code.changed_paths(base_commit=B, as_of=asOf)` | `server`                                                             |
| The server does not hold `B` or `asOf`, is older than the plugin, or does not answer | none                                                                                                                                                                                                       | none                                            | `unknown`: every call in the checkout runs with `index_base_unknown` |

When more than 20,000 files are in a local diff, more than 5,000 in the server's list (it
caps the list there), or a local diff does not finish in time, every call runs with
`base_diff_capped`. A symbol answer also needs its definition's file unchanged, since its
line numbers come from that file.

The proof covers `asOf` as the hook's repository entry names it, and that entry is cached
for up to ten minutes while the index moves on. So a read answer is an outline whose
`as_of.commit` is `asOf`, and a symbol answer needs the outline of its definition's file,
with that `as_of.commit`, to list a declaration of the same bare name at the same lines,
since `code.symbol` does not name the commit it read. The bare name is the last `::`
segment without template arguments, which both tiers spell alike: the compiler tier
scopes a file-local name under `$anonymous_namespace_<path>` or under the path, and names
a member of a template without its arguments. That outline
asks for no token budget and for the sixteen declaration kinds of `DEFINITION_KINDS`
(functions, classes, interfaces, type aliases, enums, constants and the like), so a large
file's list is not cut before the definition. Any other answer runs as `no_full_answer`:
`index_partial` when the outline does not list the definition, `index_error` for an
outline at another commit. An outline at another commit also expires the cached entry, so the
next judged call looks the repository up again, and a symbol grep it stopped keeps the
symbol's one answer.

This check narrows the window in which an answer can carry a newer commit's lines; it does
not close it. `code.outline` reads the live rows of `code_symbols` without their
`indexed_commit`, and its `as_of.commit` is the namespace's `git_head` as the serving
worker last read it.
Each worker caches that for up to 30 seconds, and only the worker that ran an ingest pass
clears it. An ingest pass moves `git_head` after it has written a commit's rows, and a
commit sliced over several passes after the last of them. So while a commit is being
written, and for up to 30 seconds after `git_head` moves on every other worker, an outline
can list the next commit's declarations under the previous `as_of.commit`, and a checkout
at that commit can get an answer for a file the next commit changed. Closing the window
needs `code.outline` to report the commit its rows were indexed at.

The committed part depends on commits alone, so it is cached in `$TMPDIR` per checkout,
`HEAD` and `asOf` (`code-local`): a day when built from commits, ten minutes when the
server did not hold a commit or is older than the plugin, a minute after a timeout or a
missing mirror. A cached server answer is kept only while its remote ref still names the
same commit, so a fetch that moves it recomputes the base. The server's lists are cached
the same way per server, namespace and commit pair (`code-changed`). `git status` runs on
every call, so an edit is seen at once and no cached answer lags it.

There is no overlay of local content on the index: a file the checkout changed runs where
it is, and the index answers only what it holds as it is. A refusal names `asOf`, says the
call ran nowhere, and ends with how to run it anyway; the identical call within ten
minutes runs (`repeat_allowed`).

The closed sets every verdict and event names (clients, decisions, reasons, tool names)
are in `lib/code-contract.mjs`. The server keeps the same reasons
(`server/code/api/models_outcome.py` `SHUNT_PASS_REASONS`), and
`tests/unit/test_code_observability.py` checks that the two agree.

## Invariants

- A code namespace is one branch; every `code_*` row is keyed by `(org, namespace)`.
- `git_head` advances only after every file of the commit is written.
- `treesitter.symbol_id` is the only symbol-id function, used by both tiers and the read
  path.
- Chunk ids are content-addressed; an unchanged chunk is not re-embedded.
- A stamped module's code change re-derives its stages for its language family in every
  namespace; comments and docstrings never do.
- A delta apply is idempotent and tombstones what the producer stopped emitting.
- The server never parses SCIP protobuf.
- Per-commit coverage is an ancestry check on the mirror, never a watermark.
- Retrieval filters `embedding_dim > 0`; a stub chunk is searchable lexically only.
- With `LOOM_CODE_GIT_PROXY_URL` set, git reaches a network remote through that proxy
  or not at all, and the proxy's password is in the environment of that git process only.
- Loom starts no git for an entry another Loom instance indexes (`indexer: "external"`).

## Source entry points

| Path                                                                                                                               | What                                                                                          |
| ---------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------- |
| `server/code/app/index/ingest_pass.py`, `repo_documents.py`                                                                        | The fast-tier pass and its documents step.                                                    |
| `server/code/app/index/ingest.py`                                                                                                  | `ingest_file`, the per-file stages.                                                           |
| `server/code/app/index/ingest_parse.py`, `ingest_chunks.py`, `ingest_edges.py`, `ingest_resolve.py`, `ingest_reconcile.py`         | `parse_for_ingest` and `_PARSERS`, chunks, edges, edge-resolution reads, the key-diff writes. |
| `server/code/domain/extract/treesitter.py`, `lang_detect.py`, `lang_*.py`, `lane_units.py`                                         | Languages.                                                                                    |
| `server/code/domain/extract/chunker.py`, `edges_treesitter.py`, `call_guards.py`; `server/code/app/index/dependents.py`            | Chunks and edges.                                                                             |
| `server/code/domain/extract/extractor_stamp.py`                                                                                    | The stamp.                                                                                    |
| `server/code/app/index/reconcile.py`, `commit_coverage.py`, `scip_delta.py`; `server/code/domain/index/compiler_tiers.py`          | Drift, coverage, tiers.                                                                       |
| `server/code/workers/scip_*.py`, `scripts/scip_harness/`                                                                           | Compiler tier.                                                                                |
| `server/code/workers/embed_recovery.py`, `summary.py`, `graph_stats.py`, `pr_history.py`, `backport_gaps.py`, `coverage_notify.py` | Background workers.                                                                           |
| `server/code/domain/index/repos.py`; `server/code/app/index/repo_registry.py`, `registry.py`, `retire.py`, `gitrepo.py`            | Entries, mirrors, namespaces.                                                                 |
| `server/code/app/index/sandbox.py`, `egress.py`, `git_proxy.py`                                                                    | Repository jobs and how they reach the network.                                               |
| `server/code/app/search/`, `server/code/store/index/`                                                                              | Reads and writes.                                                                             |
| `server/code/app/commit_cache.py`, `stable_head.py`; `server/code/domain/index/graph_stamp.py`                                     | Per-commit caches, the head-stable build, the graph stamp.                                    |
| `server/code/app/diagram/`; `server/code/domain/diagram.py`, `mermaid.py`; `server/code/store/index/diagram.py`                    | `code.diagram`: the handler and kinds, the graphs, the Mermaid text, the module reads.        |
| `server/code/app/read_bundle.py`; `server/code/domain/bundle.py`; `server/code/store/index/bundle.py`                              | Scope bundles.                                                                                |
| `server/code/domain/dir_scope.py`                                                                                                  | The `prefix` normalizer that scope bundles and module diagrams share.                         |
| `server/code/app/rename/`, `server/code/domain/rename/`                                                                            | Rename plans.                                                                                 |

## Related

- [Code index overview](../features/code-index/overview.md) (languages and tiers),
  [freshness](../features/code-index/freshness.md),
  [history and PRs](../features/code-index/history-and-prs.md).
- [Code index operations](../operations/code-index-operations.md).
- [Adding language support](../development/adding-language-support.md).
- [ClickHouse](clickhouse.md), [operations reference](../reference/operations.md#code).
