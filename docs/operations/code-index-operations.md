# Code index operations

This page covers how to configure repositories, enable the code index workers and keep
the index current; the code index runs once an operator configures a repository. The
`code_ingest` poller is on by default; the [workers reference](../reference/workers.md)
lists every worker's default. What the `code.*` operations answer is in the
[code index overview](../features/code-index/overview.md); how the index is built is in
[code index architecture](../architecture/code-index-architecture.md).

One code namespace indexes one branch of one repository. There are two ways to add one:

| Way             | How                                         | Tiers                  | Page                                                   |
| --------------- | ------------------------------------------- | ---------------------- | ------------------------------------------------------ |
| Self-service    | dashboard **Repositories → Add repository** | parser (`code_ingest`) | [repositories](../features/code-index/repositories.md) |
| Operator config | `LOOM_CODE_REPOS_JSON`                      | parser + compiler      | this page                                              |

An operator entry for a namespace a member added from the page is skipped
([adding repositories](../features/code-index/repositories.md)).

Run `loom code` inside the container that runs the workers (`loom-workers` in
`dev/docker-compose.cloud.yml`, `loom-server` on single-container stacks), so it uses the
deployment's `.env`, git mirrors and ClickHouse:

```bash
docker exec loom-workers loom code stats --namespace code-myrepo
```

`--org` / `--namespace` default to `LOOM_CODE_ORG` / `LOOM_CODE_NAMESPACE`. Pass both
when the deployment indexes more than one repository.

## Prerequisites

- **The image.** It includes the parser grammars (the `code` extra), Go with scip-go,
  Node with scip-typescript and scip-python, npm, pnpm, Yarn and Bun for
  automatic TypeScript dependency preparation, and a JDK, Maven and scip-java for the
  JVM harness ([JVM toolchain](#jvm-toolchain)). Docker users do not install these
  on the host. ClickHouse is the only required running service.
- **Native server toolchains.** Install Python 3.12+, Git and Node.js 22+ with npm,
  then run these commands from the Loom checkout before starting the server:

  ```bash
  pip install -e ".[code]"
  sh scripts/install-code-toolchains.sh
  export PATH="$PWD/var/code-toolchains/bin:$PATH"
  ```

  The script installs pinned TypeScript/Python indexers and package managers without
  requiring root. Keep that `PATH` in the environment of the Loom server, including
  its service manager. Native Go indexing additionally needs Go and scip-go:
  `go install github.com/scip-code/scip-go/cmd/scip-go@v0.2.7` (put Go's bin directory
  on the server's `PATH`). C/C++ needs scip-clang and the project's build setup.

- **An embedder.** Chunks are embedded with the server's `LOOM_EMBEDDING_MODEL`.
  `loom code backfill --embed` refuses the fake embedder unless you pass
  `--allow-fake-embedder` (development only), and exits 2 before indexing when an
  HTTP provider refuses the credentials: a 403, a 401 outside the workload-token
  bearer mode, where the next call reads the token file again, or Gemini's 400 for a
  bad key, from its own API (`API_KEY_INVALID`) or its OpenAI-compatible endpoint.
- **Writable git mirrors.** The workers run as uid 999 and fetch into the bare clones
  under `var/code_repos` (bind-mounted into the containers). The host operator shares
  that directory with them through a group, gid 999 here. Prepare it once.

  ```bash
  mkdir -p var/code_repos
  sudo chgrp -R 999 var/code_repos && sudo chmod -R g+rwX,o-rwx var/code_repos
  sudo find var/code_repos -type d -exec chmod g+s {} +
  ```

  For a blue-green deploy from another checkout, point its `var/code_repos` symlink
  at the existing mirror directory. Compose requires the bind source to exist.
  Before switching the proxy, `redeploy.sh` checks access as both container users.

  The setgid bit keeps new entries in the group. Then add the host operator to the
  group and set `LOOM_CODE_REPOS_SHARED_GID=999` in `.env`, which the containers and
  the host's `loom code` commands both read. A mirror or checkout directory Loom
  creates in that group is mode 2770; every other one is 0700, open to the server's
  user only, so nothing is shared until the setting names the group. With the
  setting, the server and every `loom code` command run with umask 007: the
  directories and lock files they create are writable by the group, git's files give
  the group what they give the owner (its objects stay read-only), and other users get
  nothing. Run a harness by hand on a checkout under the root through
  `loom code entry-lock`, which runs it under the same umask. Loom changes an existing
  directory's mode only for a restricted entry: run the commands again for files an
  older build or another tool created.

  The group reads every mirror, restricted ones included, so it must hold only the
  users that run Loom: the host operator and the containers' user (`getent group 999`).
  When gid 999 is already a system group with other members (`systemd-journal` on many
  distributions), run the containers with a dedicated group instead (Compose
  `user: "999:<gid>"`) and use that gid in the commands and the setting. Keep every
  path the host and the containers share (`code_repos_root`, `code_scip_checkout_dir`
  and each entry's `git_dir` and `scip_checkout_dir`) inside the prepared directory: a
  directory or lock file Loom creates elsewhere takes its parent's group under a
  setgid parent and the creating process's group otherwise, and with the umask that
  group could write it.

  The umask covers every file those processes write, outside the root too, where a
  file takes the writer's primary group: the host operator's primary group must be
  its own (a user private group, the default on most distributions), not one shared
  with others such as `users`.

  Upgrade the host checkout that runs `loom code` jobs together with the image, and
  run the commands above again once a colour deployment's previous colour has stopped.

- **A GitHub token** (`LOOM_CODE_GITHUB_TOKEN`, or `github_token` per entry) for
  merged-PR history and for private remotes. On a Forgejo host the entry's
  `github_token` is that host's token, never `LOOM_CODE_GITHUB_TOKEN`
  ([PR history from Forgejo](../features/code-index/history-and-prs.md#forgejo-hosts)).

## Configure the entry

`LOOM_CODE_REPOS_JSON` is a JSON array with one object per indexed branch. Fields an
entry leaves out fall back to the scalar `LOOM_CODE_*` settings; an entry for a
repository other than the scalar `LOOM_CODE_REPO` derives its `git_remote`
(`https://github.com/<owner>/<name>.git`) and `git_dir` (`<name>.git` beside the scalar
clone, or under `var/code_repos` when there is no scalar repository) from `repo`.

```bash
LOOM_CODE_REPOS_JSON='[
  {"org": "acme", "namespace": "code-myrepo", "repo": "acme/myrepo",
   "git_branch": "main", "public": true},
  {"org": "acme", "namespace": "code-myrepo-release-2", "repo": "acme/myrepo",
   "git_branch": "release-2", "embed_reuse_from": "code-myrepo"}
]'
```

| Field                                | Meaning                                                                                                                                                                                               |
| ------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `namespace`, `org`                   | where the index lives                                                                                                                                                                                 |
| `repo`                               | `owner/name` on GitHub, `host/owner/name` on a Forgejo host                                                                                                                                           |
| `git_dir`, `git_remote`              | the bare clone and its remote; entries that share a clone name the same remote                                                                                                                        |
| `git_branch`                         | the branch this namespace tracks                                                                                                                                                                      |
| `path_prefixes`                      | prefixes to index (list or comma-separated); an entry without it indexes the whole tree minus the built-in denylist                                                                                   |
| `exclude`                            | globs never indexed (list or comma-separated)                                                                                                                                                         |
| `embed_exclude`                      | globs indexed but never described or embedded (see below): symbols, edges, the test map and the lexical leg keep them                                                                                 |
| `exclude_generated`                  | refuse files whose content marks them generated (`Code generated … DO NOT EDIT.`, `@generated`)                                                                                                       |
| `include_contrib_paths`              | vendored `contrib/` paths to index anyway, so their definitions bind the repository's call sites                                                                                                      |
| `depends_on`                         | other code namespaces this code calls into; a definition missing here is looked up there                                                                                                              |
| `embed_reuse_from`                   | a namespace whose embeddings are reused when the chunk text is identical (a release branch of the same repository)                                                                                    |
| `public`                             | the repository is public on its host: anyone in the org can join its index as a reader at once                                                                                                        |
| `classification`                     | `restricted` for a private repository: a maintainer approves each reader, and it is never org-readable                                                                                                |
| `scip_producer`, `scip_checkout_dir` | the compiler-tier indexer (`clang`, `typescript`, `python`, `go`; unset, the tree's build files pick; [`jvm`](#compiler-tier) only when named, never inferred, an uploaded tier) and its working tree |
| `scip_extra_producers`               | further compiler-tier producers over the same tree (a Python repository with a TypeScript frontend), each in its own checkout; a `jvm` extra has no checkout Loom manages                             |
| `git_extra_branches`                 | globs of other remote branches the shared mirror should carry                                                                                                                                         |
| `github_token`                       | per-entry override of `LOOM_CODE_GITHUB_TOKEN`                                                                                                                                                        |
| `forge`                              | `forgejo` for a Forgejo host: its pull requests are read from the host's API                                                                                                                          |
| `git_proxy_identity`                 | the user name its git presents to an operator's [git proxy](#git-through-a-forward-proxy); unset, the deployment's default                                                                            |
| `indexer`                            | who builds the index: `local` (default) or `external`, [another Loom instance](#an-entry-indexed-by-another-loom-instance)                                                                            |

Name a `git_remote` host in ASCII, as punycode for an internationalised name: a page
add refuses any other, so the two spell a host alike.

A git server under a private certificate authority needs `LOOM_CODE_GIT_CA_FILE`: a PEM
bundle git verifies https remotes with in place of the image's default roots. The bundle
applies to every git a repository job runs, the compiler tier's dependency fetches and
submodule updates included, not only the entry's remote, so include the public roots
when any of those reach a public host. Repository jobs read no system or global git
config and inherit no `GIT_SSL_CAINFO` or `SSL_CERT_FILE`, so this setting is how a
bundle reaches them. The Forgejo REST client behind a Forgejo entry's PR history
verifies the host against the same bundle, in place of its default roots, whether the
entry's `git_remote` is HTTPS or SSH, so the bundle vouches for that host too. Loom
does not check the path when it loads the setting: name an
absolute path to a file the job can see. The sandbox mounts `/etc/ssl`,
`/etc/ca-certificates` and `/usr` read-only, so `/etc/ssl` is the place to put the
bundle; a link works when its target is inside one of those trees too. A relative path,
a `~/` path, or a link whose target is outside them resolves differently there than on
the host, and git fails the job with its own words. Through the forward proxy, `LOOM_CODE_GIT_PROXY_CA_FILE` takes its
place when set.

The setting settles trust, not reach. In the sandbox the egress proxy refuses a remote
whose name resolves to a loopback, private or link-local address, whatever bundle is
set, and no setting admits one. A forge on a private address therefore indexes only as an
operator repository on a host that does not run the sandbox (see _Without the sandbox_).

`embed_exclude` (`LOOM_CODE_EMBED_EXCLUDE` for the scalar entry, and for a
`LOOM_CODE_REPOS_JSON` entry without its own list) applies to configured entries only: a
self-service entry has none and is embedded in full. The chunks of a matching path carry
the `unembedded by design: reference (embed_exclude)` marker: no writer describes or
embeds them, and the coverage counts leave them out. The `code_summary` pass writes no
card for such a file. The globs apply to chunks written after they change:

1. Adding a glob leaves the path's existing vectors in place until a chunk's content
   changes, and its existing card in place until the file changes.
2. Removing a glob leaves the path's chunks without a vector and outside the coverage
   denominator, so `code.repos` still reports them covered. No writer re-embeds an
   unchanged chunk: a chunk is embedded when its content changes, and to embed them all,
   index the repository into a new namespace with `loom code backfill`. The file's card
   comes back at the next `code_summary` pass.

An entry whose `git_remote` is a local path or `file://` mirror is known by its `repo`,
which a page add of the same repository must match: name a mirror of a repository on a
host other than GitHub as `host/owner/name` in `repo`.

`public` is read when `loom code init` first registers the namespace; editing it later
does not change the join policy, which a maintainer changes with `code.repo.set_access`.
A configured entry starts with no maintainer. `POST /v1/admin/namespace.adopt` refuses a
restricted namespace, and no route or command installs the first direct grant on a
configured restricted namespace, so a private repository is set up in this order:

1. Configure the entry without `classification`, with `public` false (the default) and no
   `org_readable`, and leave `LOOM_CODE_ORG_READABLE` at its default, `false`. Until step
   3 the namespace is standard: a grant there, or a token whose claim covers it (a `*`
   claim included, not only one naming it), reads it.
2. Run `loom code init` for it, which writes the namespace's directory row (adopt answers
   `NAMESPACE_NOT_FOUND` before that), and adopt it for its maintainer. Do not run
   `loom code backfill` (or any `loom code backfill-*` command) yet: a configured entry
   gets no first index, PR history, backport verdicts or extra branches
   (`code.repo.add_branch` answers `REPO_NOT_INDEXED`) until the backfill writes its
   `git_head` watermark, so nothing of the repository is indexed until you run it. The
   entry's git mirror is cloned meanwhile, and its history reads pass the same gate, so
   finish step 3 before handing out `*` tokens of the org.
3. The maintainer restricts it with `code.repo.set_access` (`classification: "restricted"`
   and `join_policy: "approval"` or `"closed"`; both are required); then set
   `classification: "restricted"` on the entry as well, so the index stays restricted
   before the registry is read and if the directory row is lost. Wait the number of
   seconds `code.repo.set_access` returns in `effective_within_s` for the change to
   reach all serving processes. Check `code.repos` with the maintainer's
   token and with a same-org token outside the restricted scope. The maintainer's row
   has `readable: true`; the other token must not get a readable row. If either check
   fails, do not index the repository. Once both checks pass, run `loom code backfill`.
   Mirrors and compiler-tier checkouts are created at mode 2770
   when they belong to `code_repos_shared_gid`, open to the server's
   user and that group only, and 0700 otherwise (see "Writable git mirrors"); one an
   older build created, or whose mode was changed by hand, is set to that mode at once
   on the host that serves the call, and on every other host that holds it at that
   host's next mirror round, once the host reads the namespace's directory row as
   restricted (within half a minute). Only the directory itself changes: what an older
   build created inside it needs the commands in "Writable git mirrors".

The restriction is per branch: each branch's index is its own namespace. A person whose
own token reads the repository on its host can still add another of its branches with
`code.repo.add`, into a new standard namespace; that person can already read the
repository. Set up each configured branch of a private repository in the order above.

An entry that names no `scip_producer` keeps `scip_checkout_dir` for C/C++ (see
[Compiler tier](#compiler-tier)), so name the producer when you prepare that tree for
another language.

The repository's `.gitattributes` `linguist-generated` / `linguist-vendored` patterns
and a `.loomignore` file at the indexed commit are honoured as excludes. A dependency
vendored as a git submodule is not in the bare mirror; give it its own entry and name it
in `depends_on`. The gauge `loom.code.repos_config_errors` reports entries the server
could not use (invalid JSON, a nameless entry, a namespace with `.` or `/`, a duplicate
namespace, a clone an earlier entry holds with another remote, an `indexer` that is
neither `local` nor `external`); 0 means the value parsed
clean. While it is not 0 the mirror sweep removes nothing on any host, so the mirrors,
checkouts and lock files of removed repositories stay until the error is fixed. Entries
that share a `git_dir` share its clone only when their `git_remote` values, after the
defaults, are the same string: branches of one repository use one spelling of the
remote, and a fork beside its upstream sets its own `git_dir`. Name one clone with one
spelling of its `git_dir` in every entry that shares it. On a case-insensitive volume,
two `git_dir` values that differ only in case are one directory; the check sees that
once the directory exists, and before the first clone both spellings pass. Use clone
paths that differ by more than capitalization. Validate the JSON before a restart with
`docker compose --env-file .env -f dev/docker-compose.cloud.yml config`.

Who can read an index is governed by the namespace's join policy and grants ([tokens and
grants](../guides/tokens-and-grants.md)). `LOOM_CODE_ORG_READABLE=true` lets
authenticated org members read standard code namespaces without a grant; the default is
off. Restricted namespaces still need a token naming the namespace and a live direct
grant, except for a token that wields `platform_admin`
([who wields platform_admin](../architecture/security.md#who-wields-platform_admin)); see
[restricted namespaces](../guides/tokens-and-grants.md#restricted-namespaces-classificationrestricted).

### An entry indexed by another Loom instance

`indexer: "external"` marks an entry whose index another Loom instance builds:

```bash
LOOM_CODE_REPOS_JSON='[
  {"org": "acme", "namespace": "code-myrepo", "repo": "acme/myrepo",
   "git_branch": "main", "indexer": "external"}
]'
```

This deployment's workers do not clone, fetch or index such an entry, and no replica
keeps a mirror of it. No operation of this build takes an index from another instance,
so the entry has no index: `code.index_status` reports `indexer: external` and, in
`quality_warnings`, "No index of this entry has been received from its indexer yet."

- A read that needs git history answers
  `no_git_mirror: acme/code-myrepo is indexed by another Loom instance` on every host,
  whatever `LOOM_GIT_HISTORY` says.
- An ingest pass writes the entry's directory row, so roles can be granted on the
  namespace, and then leaves the entry alone. The compiler-tier workers skip it, and the
  lag gauges export no point for it.
- No repository job is owed to it. It does not count for the sandbox probe and
  `repo_jobs_unsandboxed`, for `code_repos_untriggered` or for `memory_links_behind`.
- `git_dir` and `git_remote` are derived as for any entry, and nothing clones or reads
  them. Entries on one `git_dir` are read as branches of one repository, so the entry is
  skipped, as any entry is, when another holds its `git_dir` with another `git_remote`:
  give one of the two a `git_dir` of its own. The [sweep](#mirror-housekeeping) removes
  a mirror or checkout under `LOOM_CODE_REPOS_ROOT` left from the time this deployment
  indexed the entry, as one no entry names; one elsewhere stays until you remove it.

What would index the entry here, or read its mirror, refuses it:

| Refused                                                                                                  | Answer                                                                                                                         |
| -------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------ |
| `code.refresh`, `code.reindex`, `code.repo.add_branch`                                                   | 422 `INDEXED_ELSEWHERE`                                                                                                        |
| `loom code init`, `backfill` (its index phases), `reconcile`, `repack`, `scip-full`, `lint-instructions` | exits with "… is indexed by another Loom instance: run this command on that instance"                                          |
| `scripts/scip_harness/run_python_delta.sh` without `DELTA_OUT` (the Python tier run by hand)             | exits with "run_python_delta: … is indexed by another Loom instance: run it on that instance", before it fetches or checks out |

`loom code backfill --phase embed` reads the database only and still runs. An `indexer`
that is neither `local` nor `external` skips the entry: indexing it here would clone a
repository meant for another instance. Add the key once every replica runs a build that
reads it; an older build ignores it and clones the entry's remote
([rolling upgrades](../architecture/rolling-upgrades.md), rule 152).

## First index

```bash
docker exec loom-workers loom code init     --namespace code-myrepo --org acme   # optional: bare clone + index state
docker exec loom-workers loom code backfill --namespace code-myrepo --org acme --embed
docker exec loom-workers loom code backfill-prs --namespace code-myrepo --org acme --months 12
```

- `init` is optional: the ingest pass clones a missing mirror in the background, for an
  operator-configured entry too, and logs the path it clones into (`loom doctor`'s
  `code_mirrors` line names an operator `git_dir` that is missing, so a mistyped path
  is not a silent multi-GB clone; on a host with `LOOM_GIT_HISTORY=none` the line says
  the host keeps no mirrors). The mirror is a cache of the remote ClickHouse
  records: every serving host clones the mirrors of indexed entries at boot
  (`LOOM_CODE_MIRROR_WARMUP`) and, every `LOOM_CODE_MIRROR_FETCH_INTERVAL_S`, fetches
  the refs the ingest pass recorded in ClickHouse that it lacks (no `ls-remote`, and
  no network call when it is current). Until a host has the mirror, its history reads
  answer `no_git_mirror: cloning <entry>`; `/v1/health?include=mirrors` counts the host's
  mirrors under `mirrors`. Disk: every host holds a copy of every mirror (N replicas, N
  copies), but a workers pod in Postgres mode only its shard's
  ([entry shards](#entry-shards)), and an operator `git_dir` must be writable by the `loom`
  user. Network: a host with an empty disk makes one full clone per indexed repository; keep
  `LOOM_CODE_REPOS_ROOT` on a persistent volume so a rollout does not re-clone every mirror
  on every pod.
- `backfill` parses, chunks, and extracts symbols and edges. With `--embed`, it also
  embeds each file. It is resumable: re-run it after an interruption.
  `--phase index` then `--phase embed` splits the work, since the unembedded rows are
  the embed phase's queue. The embed phase copies vectors from `embed_reuse_from` as an
  inline embed does, and reports them as `reused`. `--commit <sha>` pins
  the tree (and implies `--no-fetch`); `--concurrency N` parallelises files; `--limit N`
  indexes a sample, which writes no first watermark and never moves a `queued` entry on.
  A run of the whole tree moves a `queued` entry to `embedding` before it writes the first
  watermark, then to `ready` once the vectors cover the chunks, read with sequential
  consistency as the worker's pass reads them; a run that finds the entry already
  `embedding` settles it the same way, and if a run ends in between, the next worker pass
  finishes it. An entry an older build's `--limit` run left `queued`
  with a watermark stays `queued` until a run of the whole tree settles it.
  A run of the whole tree (no `--paths-file`, `--languages`,
  `--contract-facets`, `--limit` or `--embedding-model-suffix`) also tombstones the rows of
  indexed files that its commit does not have, once its index phase has ended and before
  the edge pass and the watermark, and keeps a file outside the entry's `path_prefixes`
  that the commit has.
- With a local embedding model, `--embed` embeds one text per inference, each inference
  on one thread. The command's own process embeds only when the run starts no worker,
  and then runs as many inferences side by side as the CPUs it may use (its affinity,
  lowered by a CPU quota). In a run with workers, each worker runs that count divided by
  the workers started, at least one. The files in flight (`--concurrency`) feed those
  streams, so a file of many chunks is embedded across all
  of them, and `LOOM_LOCAL_EMBEDDING_BATCH_SIZE` does not apply. A process holds the
  model once (about 250 MB for `bge-small`) and about 20 MB more per stream.
  `--phase embed` and a hosted model embed as before: one batched call at a time for
  each file or page.
- One process parses and extracts at about one core. `--workers N` runs the index
  phase's batches and the edge pass in N more processes. Each worker is the
  same command, started with the same arguments, so it runs as the command does: as
  `background` traffic, under the command's query tag and operation, enrolled and
  admitted for model work, with its own connection and `--concurrency`, its own
  `cli.code.backfill` root span (stamped `loom.cli.worker`) and its own start and exit
  log lines. The cursor moves past a batch once every earlier one is written, the header
  batches are all written before the first source batch starts, and after a held batch
  nothing more is handed out. A worker resolves names and imports against what it last
  read of the index, so during the index phase it misses what the other workers are
  writing; each worker reads the index again at the sources and at the edge pass, and
  such a run owes the edge pass whatever the flags say (repairs and
  `--no-edges-second-pass` runs included), so the pass binds them against the finished
  index. One difference remains: a Python call or base class that resolves through
  another file's inherited members reads the `inherits` edges the pass has rewritten so
  far, which one process reads in tree order and the workers in the order they finish,
  so a few such edges can carry another confidence (the same edge, its target found by
  another rule). A later `loom code backfill` that finds the pass owed runs it; the
  server's own first index does not. Each worker parses in its own child, so the run holds up to N
  times the parse memory (`LOOM_CODE_PARSE_MEMORY_MB`) plus one server process per
  worker. Stopping the command (SIGTERM or Ctrl-C, to the command or its whole process
  group) or killing it stops every worker inside its batch before the worker retires,
  and a worker that fails, its retirement included, fails the command with its batch
  named, after the command has written its own end of the run.
- Without `--workers` the count is `LOOM_CODE_BACKFILL_WORKERS`, and when that is 0 (the
  default) the command sizes it: one worker for every two CPUs it may use, one per GiB
  of memory still free on the host and under the container's limit, at most 8, and one
  per 50 files. With `--embed` and a local model, a namespace's first backfill and a
  run under a twin label (`--embedding-model-suffix`) have one worker for every eight
  CPUs, so they stay in the command's own process below 16 CPUs: embedding is then
  nearly all of the work, one process already runs it on every CPU, and workers divide
  those streams into shares that idle whenever a worker's batch has less to embed than
  another's. Only the count on 8 CPUs is measured; above that the rule gives each
  worker eight CPUs (2 workers on 16, 4 on 32). A run that embeds few of its chunks
  keeps one worker for every two CPUs, as does a run without `--embed`: a later
  backfill of a namespace already indexed, which embeds only the chunks with no row
  yet, and an entry with `embed_reuse_from`, which copies the vectors that namespace
  holds. Where such a run still embeds most of its chunks (that namespace holds few of
  them, or the embedding model changed since the namespace was indexed), pass
  `--workers 1` below 16 CPUs.
  It stays at one where free memory cannot be read (no `/proc/meminfo` and
  no cgroup memory limit, as on a host that is not Linux): nothing there says a second
  worker fits, so `--workers N` or the setting names the count. It stays at one when a
  hosted embedder embeds inline: each worker sends
  its own provider calls, and nothing bounds them across processes. It also stays at one
  for a run that would not run the edge pass in one process, because batches written
  side by side owe that pass: a run with `--no-edges-second-pass`, a `--paths-file`
  or `--contract-facets` repair without `--edges-second-pass`, and a resumed run with
  no pass recorded. For
  those, `--workers N` or the setting starts the workers and the run then owes the
  pass. A pass recorded by an earlier side-by-side run, whether that run's count was
  sized or set, is owed until a run finishes it: a later run runs it even with
  `--no-edges-second-pass`, and is sized from the host because it runs the pass
  anyway. `--workers 1` keeps any run in the command's
  own process; on a host the backfill shares with a busy server, set the flag or the
  setting. The run cuts its files into about four batches per worker, from 25 to 200
  files each, so no worker waits while another finishes the heaviest batch. The cursor
  is an index into the file list, so a run resumes at it under any worker count.
- The first full backfill of a namespace also re-derives every file's edges after the
  name table is complete, so cross-file references bind (`--no-edges-second-pass` skips
  it, unless batches were written side by side by this run or by an earlier run that
  left the pass owed).
  A Python file's `super()` and inherited `self.m()` calls bind through its bases'
  `inherits` edges, which the pass itself rewrites. So once the pass ends, it resolves a
  second time, in its workers when it has them, the files it parsed as Python up to three
  levels below a class whose bases it wrote. A subclass's calls then bind whatever order
  the pass ran its files in. A subclass declared in its base's own file does not by
  itself bring that file in, since the file takes that base's bases from its own parse,
  not from the base's `inherits` edges; the files below that subclass are still resolved
  again.
  The run records that it owes the pass before its first batch and clears the record
  once the pass has run to its end with every write landed, so a resumed run, or a rerun
  after an interrupted pass, still runs it. A file that fails in the pass, or in that
  second resolution, is named on stderr and counted in `errors`, once for each of the
  index phase, the pass and the rounds of the second resolution it fails in. It does not keep the pass
  owed, whatever made it fail (its own content, or a read that timed out) and also when
  the errors make the command exit 1. A full rerun runs the pass again, as
  `--edges-second-pass` does on any run; a rerun with `--no-edges-second-pass` skips it.
  `--dialect-folder-pass` lets SQL files of undecided dialect take the dialect their
  directory agrees on.
- A failed insert of rows the index phase buffered, for example one that ran past
  `LOOM_CH_TIMEOUT_WRITE_S`, stops the run. The round of files that write belongs to
  finishes, no later round or batch starts (under `--workers`, the batches already
  running beside it finish), no watermark is written, and the command exits 1. Its last
  lines on stderr name the pass, the tables and how many rows the failed writes left
  out, then the command to run again. The count is an upper bound, because a write the
  client gave up on can still have landed. The cursor stays before that batch and an
  edge pass stopped this way stays owed, so the re-run resumes there, keeps the rows
  already in the index and writes the rest. One failed write can drop rows of several
  files, so it is not a file error: with no row left out, a run of 100 files or more
  exits 0 with `errors` at most 1% of its file count, a smaller run with none. The record of a
  file over `LOOM_CODE_INGEST_MAX_FILE_BYTES` is written on its own, and a failure there
  is that file's error. Any other failed write ends the command with the error itself
  and no such lines: the closing write of a round that a held model call or a signal
  had already stopped, a cursor or watermark write, and the insert of
  `--dialect-folder-pass`.
- `backfill-prs` loads merged-PR history from GitHub, resumable by cursor and bounded by
  GitHub's rate limit (`LOOM_CODE_PR_BACKFILL_MONTHS`, default 12), or from a Forgejo
  host's API. With a token the `code_pr_history` worker walks a GitHub entry's window
  too, `LOOM_CODE_PR_BACKFILL_PRS_PER_HOUR` (800) PRs an hour, so the command only fills
  it sooner; on one token the two share GitHub's 30 searches a minute, and a rate limit
  stops either until it runs again. `backfill-reviews`
  adds inline review comments, `backfill-assignees` requested reviewers, and
  `backfill-items` issues and PRs in any state.
- **The worker does not start a first index for a configured entry.** An entry without a
  `git_head` watermark is skipped with the note "run `loom code backfill` first". (It
  does build self-service first indexes, `LOOM_CODE_BOOTSTRAP_FILES_PER_PASS` files per
  pass.)

Then:

- `POST /v1/code.calibrate` (`ADMIN`) derives the code index's abstention thresholds, and
  the confident-hit cosine at which `retrieval_confidence` reads 1.0, from the
  namespace's own code. It samples up to `LOOM_CODE_CALIBRATE_PROBES` (200) documented
  functions across the namespace's languages and directories. Each probe embeds the first
  paragraph of the function's doc comment as the query against the function without that
  comment (a function whose doc shares a line with code, or whose body repeats the doc's
  text, is not drawn), and against a function in another language or another directory two levels
  deep (another file when every function shares one language and directory). A
  namespace that yields fewer than 20 probes with both a usable query and a distractor
  is calibrated on `bench/fixtures/code_calibration_probes.jsonl` (shipped in the image)
  instead; `probe_source` in the reply says which. The abstain threshold is capped at the
  probes' 10th-percentile query-to-function cosine: functions of one repository share
  its vocabulary, so an unrelated one, read as indexed with its doc comment, scores
  close to the right one read without it, and the distractor percentile alone would
  abstain on many right answers. When the distractors' 90th percentile reaches the
  probes' 75th, no cosine separates a right function from an unrelated one, so the
  namespace is calibrated on the fixed corpus, like one with too few probes; when the
  fixed corpus does not separate either, the cap is skipped and the calibration has no
  confidence scale. The 10th-percentile cap is over the probe pairs and does not bound
  abstention for unsampled functions or a query whose correct hit never enters the
  candidate set. Run it for every code namespace, and again
  after a change of embedding model. A namespace without its own calibration
  (`calibration.get` reads `source: cluster`) reads code on the embedder's boot
  calibration, which is derived from prose. On an embedding model that scores a right
  code hit lower than a right prose answer, answerable searches then read `medium` or
  `high`, and with `LOOM_PROMPT_PACK_MIN_CONF` unset the coding-agent plugins send one
  search pointer there, the first pick, only for a bug report whose answer the pick
  model words `high` or `medium`
  ([the pick](../features/integrations/claude-code.md#model-picked-pointers-for-a-bug-report)).
- `loom code describe --top-pct 20` (optional, LLM cost) writes one-line descriptions for
  the most central chunks. `--prefix src/auth --top-pct 100` describes one area whole: the
  files under that directory ranked within it, then those without a file summary yet.
  The prefix is a directory, with or without the trailing slash: `src/authorship.py`
  is not under `src/auth`. `--limit N`
  starts at most N description calls. `--max-usd D`
  stops before a call that would take the run's spend past D dollars: it counts each
  call in flight, and the next one, at the cost of the dearest description so far, and
  runs one description at a time until one has reported a cost. A call that costs more
  than every description before it can take the run past D, by that difference for each
  such call in flight. It refuses a description model the server's price table does not
  list, and an unlisted embedding model whose provider reports usage (OpenAI, Bedrock).
  An embedding provider that reports no usage (Gemini, an OpenAI-compatible endpoint)
  counts as 0 embedding tokens: the dollars are then a lower bound, and `--max-usd`
  caps the description calls only. The last line counts the
  chunks described, already described and remaining in the selected files, the tokens
  the provider calls reported and their price from the price table (tokens only for a
  model the table does not list):
  `describe complete: 40 described, 310 current, 1150 remaining (stopped at --limit 40); 52114 input + 1876 output tokens, 9120 embedding tokens, $0.0127`.
  A run that was bounded or interrupted is resumed by running the command again, which
  skips the chunks already described.
- `loom code stats` prints the watermarks (`git_head`, `scip_commit`, …) and live row
  counts; `POST /v1/code.index_status` answers the same from the API.

`scripts/ops/code_intel_bootstrap.sh` runs this sequence for the configured
`LOOM_CODE_ORG` / `LOOM_CODE_NAMESPACE` on the Loom host (init, both backfill phases, PR
history, calibrate, then the `bench/code_intel_qa.py` gates), refusing a fake embedder
or a server whose `/v1/health` does not answer; `--dry-run` runs only that read-only
preflight and prints the commands. It reads `LOOM_BASE_URL` and `LOOM_ADMIN_TOKEN`.

## Steady state

Enable the workers in `.env` on the workers container and recreate it. Every worker's
cadence setting and default is in the [workers reference](../reference/workers.md).

| Worker                 | Flag                                     | Does                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| ---------------------- | ---------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `code_ingest`          | `LOOM_CODE_INGEST_ENABLED` (on)          | every `LOOM_CODE_INGEST_INTERVAL_SECONDS`: fetch, then per first-parent commit re-chunk only changed content, refresh symbols and edges, tombstone deletions, build the merged PR's context pack, advance `git_head`. Hourly it also finds indexed files whose chunks predate their content at head and heals up to `LOOM_CODE_RECONCILE_HEAL_PER_PASS` per pass. Builds self-service first indexes.                                                              |
| `code_embed_recovery`  | `LOOM_CODE_EMBED_RECOVERY_ENABLED`       | embeds chunks left without a vector (provider outage, `--phase index`)                                                                                                                                                                                                                                                                                                                                                                                            |
| `code_pr_history`      | `LOOM_CODE_PR_HISTORY_ENABLED`           | syncs newly merged PRs from GitHub or a Forgejo host, and walks a GitHub entry's history window back (`LOOM_CODE_PR_BACKFILL_PRS_PER_HOUR`); resolves the commits runs reported to merged PRs ([commits and pull requests](../features/runs.md#commits-and-pull-requests)), counted as `links_resolved` and `links_pending` in `/v1/admin/workers.status`, beside `trailer_markers` and `trailers_ambiguous` for the runs a merged PR's `Loom-Run:` trailer named |
| `code_graph_stats`     | `LOOM_CODE_GRAPH_STATS_ENABLED`          | weekly: PageRank over the include graph, per-file degrees, the test ↔ source map                                                                                                                                                                                                                                                                                                                                                                                  |
| `code_summary`         | `LOOM_CODE_SUMMARY_ENABLED`              | weekly: LLM file and module cards for `code.map` (cost-capped per namespace)                                                                                                                                                                                                                                                                                                                                                                                      |
| `code_scip_apply`      | `LOOM_CODE_SCIP_APPLY_ENABLED`           | applies compiler-tier deltas uploaded through `code.scip_ingest`                                                                                                                                                                                                                                                                                                                                                                                                  |
| `code_coverage_notify` | `LOOM_CODE_COVERAGE_NOTIFY_ENABLED` (on) | a task event when a watched commit's coverage is ready in every tier                                                                                                                                                                                                                                                                                                                                                                                              |
| `code_backport_gaps`   | `LOOM_CODE_BACKPORT_GAPS_ENABLED` (on)   | the nightly backport report; runs only with `code_pr_history`                                                                                                                                                                                                                                                                                                                                                                                                     |

The per-language compiler-tier workers are in the next section.

**Push-triggered refresh.** A CI job can call `POST /v1/code.refresh` (`WRITER`) right
after a merge. It runs the same ingest pass immediately for that namespace on the replica
that received it, under the namespace's lease (`code_refresh:<org>/<namespace>`). On a
ClickHouse-only deployment, triggers landing on different replicas coalesce into one pass.
In Postgres mode the `code_ingest` pass takes the same lease for each entry it runs, skips
an entry another process holds and writes nothing more for one whose lease it lost. Once
the entry's own work in the pass has ended, it records the entry's tier health and gives
up its lease. Its fetch may predate the push, so a trigger waits for the lease, whoever
holds it, and then runs its own pass: within `wait_timeout_seconds` with `wait=true`, or
in the background for up to the `code_ingest` deadline. Only a trigger that finds a
refresh already running or waiting on its replica answers `already_running`. When the
lease store does not answer, a call with `wait=true` fails with 503 and can be sent again,
and a background trigger runs no pass. It answers 404 for a namespace no entry configures,
so the pusher never decides what gets indexed. It works with the poller disabled
(`LOOM_CODE_INGEST_ENABLED=false`); a repository of such a deployment that no CI job has
refreshed is the `code_repos_untriggered` health error
([trigger-only deployments](../features/code-index/freshness.md#trigger-only-deployments)).
After the pass it rechecks the memories linked to the namespace's code under the link
worker's per-repository lease, with no model call, so link state does not wait for the
`memory_code_links` interval; a busy lease or a failed recheck is logged and left to
that worker.

Open pull requests are not indexed; the working tree stays the client's own.

### Entry shards

Under the Postgres authority, with the workers on pods of their own
([separate workers](kubernetes.md#separate-workers)), every workers pod runs the code
workers whose work is per entry and reads the entry's git mirror over the code entries it
owns, whether or not it holds the workers lease: `code_ingest`, the compiler tiers and the
per-repository code passes
([which process runs the workers](../reference/workers.md#which-process-runs-the-workers)).
Every other worker runs on the leader alone. An entry's owner is the rendezvous-hash winner
of its mirror among the member pods, so the branches of one repository share a pod, and a
pod that joins or leaves moves only the entries it wins or won. Two pods whose reads of the
members differ may both start one entry: each run takes the entry's or the repository's
lease, or writes what a second run repeats harmlessly. An operator command run in a workers
pod (`kubectl exec`) runs every entry it is asked to.

A pod becomes a member once its mirror warm-up has cloned the mirrors it would own, and then
keeps its presence row `code_shard/<host>` in `loom.leases`. It counts as a member while
that row was renewed within `LOOM_CODE_SHARD_GRACE_S` (600 s): a restart or a rollout within
the grace moves no entry, and the entries of a pod gone for longer go to the others. A cell
with no member (every pod stopped for longer than the grace, a restore, a scale from zero)
forms instead: each pod that starts within `LOOM_CODE_SHARD_FORMING_S` (300 s) of the first
one joins at once, and none of them clones or runs an entry until that time has passed, so
each clones only its share among them. A pod that starts later joins once it has cloned its
share, as a pod added to a running cell does, and the earlier pods hold its entries until
then. Raise the setting when the pods of a cell can start further apart (nodes added for
them). A single workers pod sets it to 0, and then clones before it runs; the chart does
so with `workers.replicaCount: 1` beside `postgres.host`, unless `env`, `extraEnv`,
`secrets.extra` or `settingsFile` sets it. The chart cannot see `secrets.existingSecret` or
an `envFrom` source, and its 0 wins over a value set there. A restart within the grace keeps
the time its pod joined, so a cell whose pods all restarted is not forming. A pod standing
aside for a drifted configuration or a shut cell gate gives up its row at once.

A pod keeps the mirrors and compiler checkouts of the entries it would own: the warm-up
clones only those, and the mirror sweep removes the ones it has neither kept nor run for the
grace, so an entry that moved during a long compiler run keeps its checkout until a grace
after that run. `loom.code.mirror_bytes` gives the bytes used on a pod's mirror disk
(`heir="all"`) and, by `heir`, the share of them that pod would take over were this one
lost: the used bytes split by the size of the mirrors each heir would take, so the checkouts
and build output that go with them count too. `loom.code.mirror_disk_bytes` gives the size
of the disk. [`LoomCodeMirrorClaimFilling`](alerts.md#loomcodemirrorclaimfilling) fires when
a pod's used bytes plus the most one other pod would hand it pass 80% of its disk, and
[`LoomCodeTierSweepHigh`](alerts.md#loomcodetiersweephigh) when one pod's active sweep of a
tier stays above 3.5 hours for 8 hours. Start at `max(2, ceil(entries / 250))` workers pods.

ClickHouse-only, and with the workers on a web pod, the leader runs every entry.

## Compiler tier

The parser tier answers from tree-sitter. Where a compiler-grade (SCIP) index exists, its
symbols and references win. Each language has a worker that indexes the commits between
its own watermark and the branch head in the entry's mirror (fetched by `code_ingest`)
and applies the delta in-process, on whichever process holds the workers lease. A
compiler tier does not wait for the parser tier's `git_head`; only an entry's first
index does.

| Language   | `scip_producer` | Worker flag                                                   | Host needs                                                                                                          |
| ---------- | --------------- | ------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------- |
| C / C++    | `clang`         | `LOOM_CODE_SCIP_DELTA_ENABLED`, `LOOM_CODE_SCIP_FULL_ENABLED` | clang 22, CMake and ninja (in the image) and scip-clang (in the amd64 image; elsewhere `LOOM_CODE_SCIP_CLANG_PATH`) |
| TypeScript | `typescript`    | `LOOM_CODE_SCIP_TS_DELTA_ENABLED`                             | Node and the pinned indexer/package managers (included in the image); dependencies are prepared automatically       |
| Python     | `python`        | `LOOM_CODE_SCIP_PY_DELTA_ENABLED`                             | scip-python (in the image)                                                                                          |
| Go         | `go`            | `LOOM_CODE_SCIP_GO_DELTA_ENABLED`                             | Go and scip-go (in the image)                                                                                       |

Java and Scala have no worker. For an entry that names `jvm` as its `scip_producer` or in
`scip_extra_producers`, run `scripts/scip_harness/run_jvm_delta.sh` with a writer token on
a host or CI job that has `mvn`, a JDK 17 or later and scip-java ([JVM toolchain](#jvm-toolchain)), under
`loom code entry-lock --org ORG --namespace NS --tier jvm -- <command>` so that no other
pass runs on the entry at the same time and the run is recorded as the tier's health.
`code_scip_apply` must be on: it applies the upload and moves `scip_commit_jvm`. Each Maven
module builds as a repository job in a temporary worktree of the indexed commit, so the
checkout's working tree (its tracked files, local edits and build output) is neither
written nor cleaned. The pass does write to the checkout's repository: an upload fetches
the indexed commit into it, and a pass that builds registers its worktree there (removed
when the pass ends, left behind if the pass is killed), so a checkout this user cannot
write fails. Those git commands run no hook, whatever the checkout's `core.hooksPath`
names: a hook would run outside the sandbox with the pass's credentials. The worktree holds no submodule content, so a build that reads a submodule
fails. Inside the sandbox Maven reaches public repositories through the job's relay alone
(Maven Central, unless a pom names another) and never reads the operator's
`~/.m2/settings.xml`, so a build that resolves through a private mirror or a repository
that needs credentials fails. A failed build uploads nothing. Scala needs the SemanticDB
compiler plugin declared in the module's pom; the harness README has the setup and the
module rules. An upload builds only a module the entry keeps a source of: one whose sources
all lie outside its `path_prefixes` or are refused by its `exclude` globs, or by the
built-in denylist when `LOOM_CODE_INGEST_DENYLIST_BUILTIN` is on, is a skip line with no
scip-java build of its own. The root `mvn install` still builds every module the root pom
lists, so a refused module that fails there fails the pass when a kept module is
Scala-only or resolves a sibling the install left out: take such a module out of the root
pom's `<modules>`. A JVM upload from any other uploader
(`scip_to_delta.py --producer scip-java` in a CI job) must name `--indexed-at`, the Unix
second the fast tier reached the commit: `code.repos` gives it as the entry's `indexed_at`,
the `git_head` row's time (`YYYY-MM-DD HH:MM:SS`, UTC), which dates only the commit
`git_head` names. The converter refuses to upload without it, and `code_scip_apply` fails
such a batch before it writes a row or moves `scip_commit_jvm`. The converter also reads
the source to bound every call edge, under `--source-root`, else the index's
`project_root`: the directory at the commit that the index's document paths are relative
to. For one module's scip-java index converted with `--path-prefix`, that is the module
directory; for an index `semanticdb_to_scip.py --prefix` merged, the repository checkout.
A document whose source the root does not hold carries no call edges, and the converter
prints one warning with their count and the root it read.

An entry that names no `scip_producer` gets every tier whose build file its tree carries:
`go.mod` (at any depth) for Go; `tsconfig.json`, `jsconfig.json` or `package.json` at the
root for TypeScript; a root `CMakeLists.txt` for C/C++; `pyproject.toml`, `setup.py` or
`requirements.txt` at the root for Python. `code.index_status` lists them as
`compiler_candidates`. Name the producer where a build file is incidental, such as a C++
repository whose `pyproject.toml` only serves its test tooling. Add tiers beside a named
producer with `scip_extra_producers`. A tier the tree's build files identify, that the entry
does not select and that has no watermark, is noted in `quality_warnings` with how to select
it, and keeps that note when it is left out on purpose. A repository added from the
dashboard keeps the producer it was added with and has no `scip_extra_producers`, so its
note says that selecting the tiers means removing the repository, which purges its index,
and adding it again with no producer. Each tier works in its own tree: the named producer
(C/C++ when the entry names none) in `scip_checkout_dir`, every other one in
`<scip_checkout_dir>.<producer>`. On Loom Lite with `code_scip_apply` off, a tier that is
switched off is noted with the variable that turns it on, with or without a watermark. While
`code_scip_apply` runs, each upload it applies moves the watermark of the tier it names: a
switched-off tier with a watermark gets no note, and one without is noted as having no
applied upload, with `code.scip_status` named for a batch already sent.

**Tier scheduling.** A tier's pass starts at the entry its last pass left as its cursor,
and before each entry compares the entry's last run on this process with the time left
before the pass's deadline. The first entry of a pass always runs. When a later one's last
run would not fit, the pass ends there, behind: the next pass starts at that entry after
`LOOM_CODE_TIER_BEHIND_INTERVAL_SECONDS` (5) instead of the tier's interval. So an entry
waits at most one sweep of the others, however long they run. A run counts when it applied
a delta or failed; an entry with no known run, as after a restart, runs. The gauge
`loom.code.tier_sweep_seconds` sums the last runs per tier: `scope="all"` for every entry
this process runs, and `scope="active"` for those that ran in the last 7 days. A sweep
longer than the tier's interval means its entries wait longer than the interval.

All the workers are enabled by default (Loom Lite starts with them off: its
[defaults](../architecture/loom-lite.md#defaults)), and the Docker image carries every
indexer: scip-python, scip-typescript, scip-go, and for C/C++ clang 22, lld, CMake, ninja
and scip-clang. Upstream builds scip-clang for x86_64 Linux only, so the arm64 image has
the rest of the C/C++ toolchain but no scip-clang: point `LOOM_CODE_SCIP_CLANG_PATH` at
your own build, or the C/C++ tier records `scip-clang missing` as a skip. Each worker
initializes a missing or empty working tree directory as a Git repository and fetches
each commit into it from the entry's mirror, so a new leader starts from nothing.
With `LOOM_CODE_COMPILER_SHARE_MIRROR_PACKS` on (off by default; turn it on once no
older build serves, [upgrades](upgrades.md) step 8), the checkout's packs are hard links
of the mirror's (each marked by a `.keep` file; an operator's own `.keep` stays),
so a tier costs its working tree rather than a second copy of the repository; the
mirror's clone and fetches always write packs, never loose objects. A
checkout that already holds its own copy, from an earlier version or an operator,
drops it in the checkout gc of the tier's next pass with a new commit (for C/C++, the
full-index worker's), which keeps the shared packs. That gc runs only with room for
the checkout's own bytes plus `code_mirror_gc_margin_gb`; on a fuller volume the copy
stays until there is room, so free space, or remove the checkout to have the next pass
recreate it shared. The checkout stays a standalone repository. Hard links need the
checkout on the mirror's filesystem, and the kernel refuses a link to another user's
pack file the server cannot write (`fs.protected_hardlinks`): there the checkout keeps
its own copy, gc'd every `code_mirror_gc_interval_h` as before, and the log says so
once.
An existing checkout must be the root of a standalone Git working tree, with its
`.git` directory inside the checkout. Compiler Git jobs need writable metadata
there. Linked worktrees, external Git metadata, regular files, bare repositories and
nonempty directories without their own working tree are refused without replacing
their contents. Use a separate empty path for the compiler checkout, or point
`scip_checkout_dir` at an existing standalone checkout root.
A worker whose project prerequisites are absent records a skip in `workers.status`; the Tree-sitter tier
remains available. TypeScript projects have their dependencies installed
automatically in their checkout.

Compiler reconciliation batches file paths and symbol keys by both item count and
serialized UTF-8 size. Long qualified names and multibyte paths therefore split into
smaller reads within the default ClickHouse HTTP form-field limit. A symbol key
larger than one field is reconstructed from bounded parameters; names and identifiers
remain exact.

The C/C++ harness runs the repository's CMake configure (compile database only, no build)
on the first run in a tree, or when its `CMakeCache.txt` is missing, was made in another
directory, or names a compiler other than the one it picks: the first of `clang-22`,
`clang-21`, `clang-18` and `clang` on the workers' `PATH`
(`/usr/bin:/bin:/usr/local/bin`), so a host that installs a clang earlier in that list
configures each tree again once. It runs the configure again on the existing cache before
a full index and for a delta whose window adds a `.cpp`, `.cc` or `.cxx` file or adds,
changes or deletes a `CMakeLists.txt` or `.cmake` file, because the compile database lists
only the translation units of the tree it was configured on. A reconfigure that fails
fails the run with CMake's last lines, and the entry's `clang` record (`clang_full` for a
full index) reads failing with kind `cmake` (`disk` when the disk is full). A failed delta
moves no watermark, so its window, with the translation units it adds, is retried every
pass; a full index is retried 6 hours later, as any failed full run is.

A large C++ tree is the heavy case: a ClickHouse-sized checkout with its submodules
and build tree is about 30 GB beside the mirror, and scip-clang holds a translation
unit's AST per job (a few GB each), so `LOOM_CODE_SCIP_CLANG_JOBS` should fit the
memory the workers process has. The full index of such a tree takes about an hour.

- **C/C++ delta cap.** The worker indexes changed translation units, including those
  that include a changed header, up to `LOOM_CODE_SCIP_DELTA_MAX_TUS` (200); above the
  cap it indexes only the changed `.cpp` files. A delta that reconfigures CMake runs the
  configure inside the same `LOOM_CODE_SCIP_DELTA_TIMEOUT_SECONDS` (3600) as the index;
  a timed-out delta leaves `scip_commit` where it was, so the next pass retries a larger
  window.
- **Delta caps.** The server reads a compiler tier's delta (every tier, delta or full
  run) only when it is a regular file, not a link, and applies it a round of files at a
  time (`server/code/app/index/delta_file.py`). It first counts the delta's `{`, `[`
  and `,` bytes, then parses every value once and checks each file entry, and only
  then reopens it and reads the files again a round at a time for the apply. So a
  delta over a cap, or one that does not parse, fails the entry's pass before anything
  is applied. The caps hold as read when the delta is opened; a changed value reaches
  the next pass. A delta tier whose delta was refused over a cap, or as a link or a
  non-regular file, holds that run: later passes skip the entry without running the
  harness, and its failing record stands. The hold keeps the run's inputs: the window
  (the tier's watermark to the branch head), the caps, the entry fields and settings
  the tier's harness reads (`exclude_generated`, `scip_ts_projects`,
  `LOOM_CODE_SCIP_TS_PATHS`, `LOOM_CODE_SCIP_DELTA_MAX_TUS`) and the Loom release. A
  change to any of them releases it on the next pass: a raised cap, a new branch head,
  a watermark another run moved (`loom code scip-full`, a batch apply), a changed entry
  field or an upgrade. An indexer upgraded within one Loom release does not.
  - `LOOM_CODE_SCIP_DELTA_FILE_MAX_MB` (180 MiB) bounds the file's bytes and
    `LOOM_CODE_SCIP_DELTA_MAX_NODES` (6,000,000) its counted bytes, which bound the JSON
    values the parses build. They bound the work of a pass. Its memory is the round
    below plus a record of each file entry and deleted path: about 70 B each, as many
    as the node cap allows (a minimal entry costs 2 counted bytes, a deleted path 1:
    about 3 million entries, some 200 MiB, or 6 million deleted paths, some 400 MiB,
    at the default), and their paths' text (at most 4,096 bytes each), which the byte
    cap bounds. A large C++ tree's full run writes over 500 MiB in entries of tens of
    KB, a few MiB of bookkeeping: raise both for it.
  - `LOOM_CODE_SCIP_DELTA_ROUND_MAX_NODES` (3,000,000) bounds one round's memory: the
    counted bytes one apply round parses. A round holds at most 100 files, and is
    released before the next is parsed; one file entry alone may fill it, and a file
    entry over it fails the pass, naming the entry. Any other value that large (a
    deleted path, a header value, an ignored key) reads `delta invalid`, since the
    harness never writes one; the deleted paths are read one at a time. A fixed cap of
    64 million characters, not a setting, bounds one value's and one round's text the
    same way; a real entry has about 32 characters per counted byte, so for one it binds
    near 2,000,000 counted bytes. The largest file entry of a large C++ tree's full run
    holds about 600,000 counted bytes (some 100,000 edges), about a fifth of the round
    budget and a third of the character cap. The densest round repository code can write
    (minimal symbols) peaks at about 1.8 GiB resident while it is read at the default
    budget (measured with `ru_maxrss`; about 330 B per counted byte of Python objects,
    the rest the allocator's); a value's text near the character cap (up to 4 bytes a
    character) may be held up to three times while the read buffer grows, so the worst
    round's read is about 2.5 GiB, whatever the delta's size. Its apply holds that
    round's rows on top (the live rows read for its paths and the new rows to insert),
    about as much again for a round of new symbols, so size the worker for about twice
    the read. A real file entry of a C++ delta has one counted byte per about 32 bytes:
    a round is its 100 files long before it reaches the budget. To measure the read of
    the densest default round from a source checkout:

    ```bash
    .venv/bin/python -c "import resource, tempfile, pathlib; from server.settings import settings; from server.code.app.index.delta_file import open_delta; p = pathlib.Path(tempfile.mkdtemp()) / 'delta.json'; n = settings.code_scip_delta_round_max_nodes // 2 - 10; p.write_text('{\"commit\":\"c\",\"files\":[{\"path\":\"a\",\"symbols\":[' + ','.join(['{\"qualified_name\":\"\"}'] * n) + ']}]}'); list(open_delta(p).rounds(100, lambda x: True)); print(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss >> 10, 'MiB peak RSS')"
    ```

  An invalid delta fails the pass with a short `delta invalid: <reason>` naming its
  first problem (for an entry, `file entry <i>: …`), not pydantic's list of every bad
  item. `--keep-delta` keeps the delta as the harness wrote it, before it is parsed
  (the byte cap still applies), as a file only the user that ran the command can read
  (mode 0600).

- **C/C++ full index.** `code_scip_full` re-indexes one entry per pass: an entry whose
  `scip_commit` is not seeded yet (the delta skips it with "watermarks not seeded"), and
  every entry once its last applied full run is `LOOM_CODE_SCIP_FULL_EVERY_HOURS` (168)
  old, which heals capped deltas. A run that fails is retried 6 hours after it failed,
  and one killed with its pod (a rollout) 6 hours after it started. A
  base-unknown delta clears `scip_commit`, so the entry gets a full index next. The pass
  runs under the entry lock with `LOOM_CODE_SCIP_FULL_TIMEOUT_SECONDS` (8 hours) for
  the harness and six more for the checkout move, the apply and the repack.
  `loom code scip-full` runs the same index by hand (`--keep-delta` saves the delta so an
  interrupted apply can be re-run with `--apply-delta`), and `loom code scip-delta` one
  delta pass, which prints a `RESULT:` line.
- **C/C++ submodules.** The tier fetches submodule pins with the entry's access
  token, so a private submodule whose `.gitmodules` URL is an absolute https URL under
  the remote's owner needs no other credential. The owner is matched as written, case
  included, so an owner spelled in another case is fetched without the token. A
  relative URL resolves to a local path in the checkout, which has no remote; the tier
  refuses the `file` transport, so that submodule update fails. Whoever can commit to
  the repository's `.gitmodules` can point a submodule at any repository of that owner
  the token reads, so give an entry a token scoped to the repositories its submodules
  need.
- **SQL ↔ C++ crossref.** `code_crossref` rebuilds `code_test_map`'s content-reference
  rows (test queries to the files that register the functions and settings they use)
  for each C/C++ entry whose `git_head` moved since its last run. It reads the parser
  tier's chunks only.
- **Checkout housekeeping.** The full C/C++ pass (under the entry lock) and the
  Python, TypeScript and Go passes repack their entry's checkout with
  `git gc --no-prune` every `LOOM_CODE_MIRROR_GC_INTERVAL_H`, under the same rules as
  the mirrors (below). Every git command a tier runs in a checkout has auto-gc and
  background maintenance off, so no fetch starts a repack.
- **C/C++ entry locks.** The `code_scip_full` and `code_scip_delta` workers never work
  on the same entry at once: each takes the entry's lock file in `LOOM_CODE_SCIP_LOCK_DIR`
  (`var/cron/locks`), `scip.<org>.<namespace>.lock` with both names percent-encoded
  (`loom code scip-lock-path --org ORG --namespace NS` prints it). Entry lock files are
  owner-only by default. To share newly created locks across user IDs, assign the lock
  directory to `LOOM_CODE_REPOS_SHARED_GID`, give that group write and search permissions,
  and set the directory's setgid bit. A full pass waits for
  a delta already on its entry; a delta skips an entry a full pass holds and names it
  under `skipped` ("entry lock held (full pass running)"). Different entries run side by
  side. These passes also take the entry's lease (`scip_entry:<org>/<namespace>`, a key
  of `loom._migration_lock`, or a `loom.leases` row under the Postgres authority), so
  passes on two hosts exclude each other too; a dead holder's key expires after three
  times `LOOM_CH_TIMEOUT_WRITE_S`, 180 s at least. A pass that cannot take the key
  (ClickHouse or Keeper unreachable) fails instead of running on the host's file alone. A
  holder counts its key lost after half that without a renewal (a pause included),
  before another host can take it, and writes no further index row or watermark: every
  such write checks the key before each attempt it sends, a retry's included, and the pass
  ends with `EntryLockLost`. An attempt sent just before that has the other half to land,
  one and a half times its timeout. In Postgres mode the Python, TypeScript and Go passes
  take the entry's `code_tier:<tier>:<org>/<namespace>` lease the same way, without a lock
  file, and skip an entry another process holds ("entry lease held (another process runs
  it)"); ClickHouse-only deployments take none. A manual harness run goes under
  `loom code entry-lock --org ORG --namespace NS -- <command>`, which takes both locks,
  exits 75 when another pass holds the entry, and kills the command (exit 3) if the key is
  lost. It hands the command the key's holder (`LOOM_ENTRY_LEASE_HOLDER`), which the
  harness's uploads carry: `code.scip_ingest` refuses a part (409 `ENTRY_LEASE_NOT_HELD`)
  once that holder no longer has the key, so a pass that lost its entry completes no batch
  for `scip_apply`. With `--tier <producer>` it also records the command's exit as that
  compiler tier's health on the entry (`tier_health` in `code.repos`), and relays the
  command's output, stderr included, to stdout.
- **TypeScript dependencies are automatic.** Fresh checkouts install dependencies before
  compiler indexing, including development dependencies containing type definitions. Loom
  uses npm, pnpm, Yarn (classic or modern) or Bun according to the lockfile and disables
  lifecycle scripts and executable package-manager hooks. npm, pnpm, Yarn classic and Bun
  enforce an existing lockfile. Modern Yarn keeps each locked resolution that `package.json`
  still matches, resolves each range no locked entry matches, and may rewrite the lockfile's
  format version and builtin patch hashes, so a lockfile from another Yarn release installs.
  It checks the locked checksums only when their cache key matches the shipped Yarn's
  (`10c0`), and recomputes them otherwise. Plain scripts without a package manifest need no
  install. Dependency manifest/lockfile changes trigger a refresh before the next index; a
  failed or interrupted install is retried without advancing the compiler watermark.
  Downloads need network access to the repository's package registry. A private package
  registry, incompatible lockfile or generated types requiring a build can still need
  project-specific configuration. `workers.status` names the failed installer and its exit
  code, and the entry's tier-health record (`code.index_status`) holds the end of the
  installer's output. Server credentials are not passed into the installer environment,
  except the variables `LOOM_CODE_TIER_ENV_PASSTHROUGH` names for an operator's repository.
  The server reads the checkout's `package.json` (up to 1 MiB) and each install root's
  `yarn.lock` (up to 64 MiB) only as regular files, never through a link; a symlinked one
  fails the TypeScript pass even when the link points inside the repository. The indexer
  also runs Yarn to list a yarn workspace's projects, with the repository's Yarn binary
  ignored; for a modern lockfile it runs the shipped modern Yarn without the repository's rc
  file or plugins, and stops the pass when `yarn-modern` is not on the worker's PATH or is
  found only through a relative PATH entry.
- **A variable a repository's configuration reads reaches a compiler tier only by name,
  and only for an operator's repository.** Each tier sets its own variables (`PATH`,
  `HOME`, `PYTHON`, the git settings, its tool's settings) and copies only `NODE_OPTIONS`
  (and, in the Python tier, `SCIP_ENV_JSON`) from the worker. An `.npmrc` line such as
  `//registry.example.com/:_authToken=${NPM_TOKEN}` then finds `NPM_TOKEN` unset, npm
  sends the unexpanded `${NPM_TOKEN}` as its token, and the dependency install fails with
  `E401`. `LOOM_CODE_TIER_ENV_PASSTHROUGH` is a comma-separated list of variable names
  (`NPM_TOKEN,YARN_NPM_AUTH_TOKEN`). For a repository in `LOOM_CODE_REPOS_JSON`, the
  harness of every compiler tier and the TypeScript dependency install get the worker's
  own value of each named variable that is set. A self-registered repository gets none:
  any signed-in org member can add one. A name the tier sets itself keeps the tier's
  value, and the sandbox then replaces `HOME`, `TMPDIR` and, in a network job, the proxy
  variables. Empty by default: nothing is forwarded. A forwarded value reads
  `<forwarded-value>` in the server log, the tier-health record and `code.index_status`
  wherever the job prints it: as it is, URL- or form-encoded, or base64-encoded, alone
  or inside a Basic pair. In longer base64 text, such as a Basic pair, up to one base64
  character at each end of the value also carries the bits around it and stays as
  printed. A value of one or two bytes decides at most two characters there, which any
  base64 text holds, so it cannot be masked: while a job carries one, its whole output
  reads `output withheld: a forwarded value is too short to mask reliably` in the log,
  the record, `code.index_status` and every error, and the failure's kind is still read
  from the output as printed. Every copy of a short value is masked, so a named variable
  that holds a flag or a port (`true`, `443`) masks those characters wherever the job's
  output is shown, and one of one or two bytes (`1`) withholds it: name only
  credentials. The tiers read the output as printed, inside the worker, to classify a
  failure and to find the Go modules that would not build, so a value that spells part
  of a tool's words (`mod`, `skip`) changes neither; the log, the record,
  `code.index_status` and every error get the masked or withheld text alone. A
  repository's `.npmrc` or `.yarnrc.yml` decides which host receives a named token,
  and its build files can read a named
  value and send it on in any form, so a named variable is as readable as the
  repository's own files are writable: name only a credential scoped to the registries
  those repositories need. In the sandbox the registry must resolve to a public address
  (egress rules below).
- **Repository files are size-checked before they are read.** The ingest asks the mirror
  for a file's size first: a file over `LOOM_CODE_INGEST_MAX_FILE_BYTES` is not read, and
  its `code_files` row records the reason (`code.index_errors`); 0 lifts the cap. Every
  manifest the import resolver reads (the TypeScript, Python and Go project and workspace
  files) is read from the mirror up to 1 MiB, a `go.mod` up to 64 KiB and at most 200 of
  them; a larger one is skipped once per commit with a warning naming the org and
  namespace, and the imports it would have resolved stay unresolved. Outside a worker
  pass the resolver reads a file from its indexed chunks instead, which hold only files
  within `LOOM_CODE_INGEST_MAX_FILE_BYTES` (any size at 0). A barrel's re-exports are read
  under the same file cap. A binary or denylisted file over the cap is tombstoned as
  one under it is, by its path and its first 8 KiB; a generated one gets the skipped
  row, with no declarations.
- **The repository's own exclusions are bounded and fail open.** `.loomignore` and
  `.gitattributes` are read up to 1 MiB and give at most 1,000 patterns between them. A
  larger file gives no patterns, and patterns past the 1,000th are dropped, so the paths
  they would have excluded are indexed; the log names the file or the count. The
  entry's own `exclude` globs are never cut, so a path that must stay out belongs
  there.
- **A failed apply** leaves its batch `failed` with the error;
  `loom code scip-retry <batch_id>` resets it to pending.
- **Manual and CI producers** live in `scripts/scip_harness/` (`run_delta.sh`,
  `run_typescript_delta.sh`, `run_python_delta.sh`, `run_go_monorepo_delta.sh`,
  `run_jvm_delta.sh`, `scip_to_delta.py`; see its README).

### JVM toolchain

The image carries the JVM toolchain under `/opt/loom-jvm`, with `/opt/loom-jvm/bin` on
`PATH`: Eclipse Temurin JDK 21.0.13.1+2 (`java`, `javac`, `jar`), Maven 3.10.3 (`mvn`)
and scip-java 0.14.2 (`scip-java`, a wrapper that runs the jar on that JDK and passes
`SCIP_JAVA_OPTS` to `java`). The pins and their checksums are in
`scripts/code-toolchains/jvm-toolchain.env`. scip-java 0.14 needs a JDK 17 or later.

For a native install on Linux, run the same script the image runs, as a user that can
create the prefix:

```bash
bash scripts/install-jvm-toolchain.sh --prefix /opt/loom-jvm
export PATH="/opt/loom-jvm/bin:$PATH"
```

It downloads the pinned JDK for the machine's architecture (amd64 or arm64; `--arch`
overrides the detected one), Maven and the scip-java jar, checks each against its pinned checksum and
installs them into a staging directory beside the prefix, which then replaces the
prefix. A download or checksum failure exits 1 and leaves the prefix as it was. The
prefix must be outside `HOME`, where the repository-job sandbox mounts no toolchain, and
outside the Loom checkout, and must be empty, absent or an earlier install by this
script (its `.loom-jvm-toolchain` file); anything else exits 2 and nothing is removed.
Put the prefix's `bin` first on `PATH` where the JVM harness runs. The script runs on
Linux only, as the pinned JDK builds are: on macOS, for an upload run, install JDK 21
and Maven 3.9 or later with the package manager and the scip-java jar by hand.

### Disk reserve

The C/C++ full index needs more than `code_min_free_disk_gb` GiB (default 5) free on both
the checkout's filesystem and the scratch filesystem (`code_scip_work_dir`, or the system
temporary directory when it is empty). The worker checks both before it moves the
checkout and again before the harness starts, every `code_disk_check_interval_s` seconds
(default 0.5) while the harness runs, and once when it returns. The checkout move is not
sampled, so a git step is never stopped midway. Free space at or below the reserve, or a
check that cannot read it, stops the run: the harness and its children end through the
repository job's cleanup, the temporary output is removed, and the last published index
and `scip_commit` stay as they were. The tier's health record names the path it checked
(the checkout or the scratch directory) and reads `disk`, or `unknown` when the free
space could not be read; the full index is retried after `code_scip_full_retry_s`. The
delta tiers and the mirrors do not check the reserve.

The check samples free space; it does not reserve it. Leave room above the reserve for
the index output, the checkout and anything else writing to the same filesystems: the
per-file size limit of a repository job does not bound the total size of compiler shards.
It reads the free space of the filesystem under each path, which does not show an
`emptyDir` `sizeLimit` or a quota: on such a volume, size the limit for the index output
as well.

### Repository-job sandbox

**Build-based tiers execute repository code.** The C/C++ tier runs the repository's own
`cmake` configure (a `CMakeLists.txt` is a program), the Go tier runs `go mod download`
over the repository's module graph, the TypeScript tier installs the packages its
manifest and lockfile name, and the JVM harness runs each module's Maven build and the
plugins its pom declares. Treat every compiler-tier run as running code the repository's
authors wrote, on the host that runs it.

Loom runs every repository job (clone, fetch and `ls-remote`, `git submodule update`,
dependency installs and the compiler-tier harnesses) inside one boundary
(`server/code/app/index/sandbox.py`) when the host can run it. On Linux it is built on
[bubblewrap](https://github.com/containers/bubblewrap); macOS runs a Seatbelt profile
instead (_On macOS_ below). On Linux:

- its own user, pid, network, mount, ipc and uts namespaces, no capabilities, no new user
  namespaces, and a seccomp filter that refuses `ptrace`, `mount`, `unshare`, `setns`,
  a `clone` with `CLONE_NEWUSER`, `bpf`, `perf_event_open`, kernel keyrings, module and
  kexec loading, `userfaultfd`, `open_by_handle_at` and `process_vm_readv`/`writev`
  (`clone3` answers `ENOSYS`, so the C library falls back to `clone`);
- only system directories, the toolchains and the job's own paths are mounted. A
  toolchain is mounted only where it exposes none of Loom's data: never a directory
  that is or holds `var/`, the mirrors and checkouts, the env file, the
  install root or `HOME`, nor one inside `var/` or under `HOME` (the default
  `var/bin/scip-clang` is mounted as that one file). Where one of those paths lies
  inside any other mounted directory (a mirror inside the server's Python
  prefix, `var/` under a system path), an empty mount covers it inside the sandbox.
  So does one over the `var/` of `/usr/local` and of every read-only mount: a
  toolchain on `PATH` mounts its `bin` directory's parent, and a package manager's
  prefix keeps the data of the services it runs there (Homebrew's
  `var/postgresql@17`). Its `etc/` stays readable, as Homebrew's TLS libraries read
  their CA certificates there.
  The install root is the exception, since the server's Python may run from it. A host
  whose Python prefix or a system path is, or sits inside, one of Loom's data paths
  runs no sandboxed job: no empty mount could hide that data, and `/v1/health` and
  `loom doctor` report `repo_sandbox_layout_refused`. The checkout (or the
  bare mirror, for a fetch) and the output directory are writable, the checkout's
  `.git` and the harness scripts are read-only, and `/tmp` and `HOME` are a fresh
  directory removed after the job. No server environment (beyond its own settings, a
  compiler tier's job for an operator's repository carries the variables
  `LOOM_CODE_TIER_ENV_PASSTHROUGH` names), credentials, host `HOME`,
  Docker socket or other host paths;
- rlimits, set by `prlimit`: `LOOM_CODE_SANDBOX_CPU_SECONDS` (7200),
  `LOOM_CODE_SANDBOX_MEMORY_MB` (16384) and `LOOM_CODE_SANDBOX_MAX_FILE_MB` (32768),
  set before bwrap starts, bound **each process** of a job (CPU time, data memory, file
  size), not the job's total. `LOOM_CODE_SANDBOX_MAX_PIDS` (2048) bounds the processes
  and threads of **one job**: it is set inside the job's user namespace, where the
  kernel counts only that job's tasks (Linux 5.14 and later; older kernels count the
  uid's tasks host-wide). Outside it, RLIMIT_NPROC would count every task of the uid on
  the host, other containers' included. The sandbox runs the `prlimit`
  found on the server's `PATH`, so it must sit under a mounted system path such as
  `/usr`. Loom sets no cgroup; give the container its own memory and pids limits for a
  hard total. The colours set `pids_limit: 8192` on each container as that backstop.
  Each job also has a wall-clock timeout that kills its whole tree; the job's pid namespace
  guarantees no process it started outlives it;
- an OOM score: on Linux each repository job, with or without the sandbox, and each
  mirror or checkout `git gc` and repack, starts through `choom` at `oom_score_adj` 1000,
  which every process it forks inherits. The kernel ranks a process by its memory plus
  its score in thousandths of the memory the OOM applies to, so a job gets a head start
  over the server of (1000 - the server's score)/1000 of that memory. In a Guaranteed
  pod (the server at -997) that is more than all of it, so a job always goes first. In
  the chart's default Burstable web pod the kubelet gives the server 1000 - 1000 x
  request / node memory, about 875 for its 2Gi request on a 16 GiB node: the head start
  is about an eighth, and a server larger than a job by more than that goes first. In a
  BestEffort pod every process already runs at 1000, and the score changes nothing. A
  killed job moves no tier commit, and its tier retries on the next pass. Without
  `choom` on `PATH` (the image has it) jobs and gc start at the server's own score, and
  each server process logs one warning. The score is a preference, not a bound: a job
  may lower it back to the container's own;
- bounded output in the server: a job's stderr, and the stdout of a build, install or
  clone, keep only their last 1 MiB; a command whose stdout Loom parses (`ls-remote`,
  fetch) may print up to 64 MiB, and past that the whole job is killed and fails. A file
  the server reads back from a job or a checkout is a regular file, never a link: a
  compiler tier's delta up to `LOOM_CODE_SCIP_DELTA_FILE_MAX_MB` and
  `LOOM_CODE_SCIP_DELTA_MAX_NODES`, the checkout's `package.json` up to 1 MiB and each
  install root's `yarn.lock` up to 64 MiB;
- no network, except for clones, fetches, submodules and dependency downloads, and then
  only through an egress proxy outside the sandbox. It accepts `CONNECT` to ports 443,
  22 and the remote's own port, resolves the name (from `/etc/resolv.conf` alone: not
  `/etc/hosts` or nsswitch, and no search domains, so a remote needs its full DNS name),
  refuses it unless **every** address
  is public (loopback, private ranges, link-local and the cloud metadata address are
  refused, including when reached through a redirect or a `.gitmodules` URL) and
  connects to the address it vetted. Plain HTTP has no route. One job holds at most 32
  tunnels at a time. A client inside the sandbox reaches the proxy through a local relay
  (its HTTPS proxy), which bridges at most 32 connections; one more waits until a bridge
  ends. Any other connection over the cap at the proxy is refused after
  `LOOM_CODE_EGRESS_SLOT_WAIT_S` (5 s by default), and so is a relay connection while
  ssh tunnels hold some of the slots. The proxy logs the first refusal, and the total
  when the job ends if there was more than one.

  A tunnel with no byte either way for `LOOM_CODE_EGRESS_IDLE_TIMEOUT_S` (5 minutes by
  default) is closed. Once its client has sent EOF, it is closed after
  `LOOM_CODE_EGRESS_HALF_CLOSE_TIMEOUT_S` (10 s by default) without a byte from the
  server; while bytes still wait for a slow client, the idle timeout applies instead. A
  tunnel whose client sent EOF before any byte moved (a connection it gave up on) is
  closed at once. Once the proxy's side of a tunnel has ended (the server closed or
  reset it, or the proxy closed it), the relay ends its connection after at least a
  second without a byte from the client. A client that never reads what it was sent
  keeps its relay connection, and so its relay slot, for up to the idle timeout.

**On macOS** each job runs under a Seatbelt profile, which macOS ships, so nothing is
installed. A launcher (`server/code/app/index/seatbelt_exec.py`) sets the job's rlimits
and starts its command under the profile; the probe runs `true` the same way. The
profile refuses whatever it does not allow (`(deny default)`), and names each refusal
below as well, since macOS leaves some operations (process information, System V shared
memory, I/O Registry properties) allowed under that default. What the profile gives,
and where it falls short of the Linux sandbox:

- reads: the system (`/System`, `/usr`, `/bin`, `/sbin`), `/dev`'s sinks and random
  sources (`/dev/null`, `/dev/zero`, `/dev/random`, `/dev/urandom`, `/dev/tty`,
  `/dev/dtracehelper`, `/dev/fd`), the command line tools, the Xcode whose git
  `/usr/bin/git` runs (the one `xcode-select` chose or, when none was chosen, the one
  `xcode-select -p` finds) and the server's `DEVELOPER_DIR` if it is set, the CA
  certificates, the user and group files, the server's Python, the toolchains on the
  job's `PATH` (by the same rule as on Linux) and the job's own paths. Nothing else: not
  `HOME`, `/Users`, `/Volumes`, the rest of `/opt` and `/private`, other temporary
  directories, Loom's data beyond the job's own checkout or mirror, the `var/` of
  `/usr/local` and of a toolchain's prefix, where a package manager keeps its services'
  data, or any other device, such as the uid's terminals (`/dev/ttys*`). Unlike under
  bubblewrap, any file's metadata (whether it exists, its size and times) stays
  readable, so a path resolves. A hard link, clone or copy of a file the job cannot
  read is refused too. A path matches in any case the volume accepts (APFS by default
  ignores case), so a `PATH` entry that spells `HOME`, or a directory in it, in another
  case is not mounted either;
- toolchains: as on Linux, none under `HOME` is mounted, so a compiler tier on a Mac
  finds only tools installed elsewhere (a package manager's prefix's `bin/`, a `node`
  and `scip-typescript` outside `HOME`). macOS checks running a program apart from
  reading it, and the profile allows both in the same places: a job runs programs from
  the system, the toolchains and its own paths alone, so a binary under `HOME` or in a
  prefix's `var/` does not run, by name, by its full path, through
  `/System/Volumes/Data`, in another case or through a link the job makes. A
  tool installed under `HOME` (`~/go/bin`, `~/.local/bin`) does not run even when it
  reads nothing there: install it outside `HOME`. Every repository job of a Mac host
  runs under the profile, those of `LOOM_CODE_REPOS_JSON`'s entries included;
- writes: the job's writable paths, its scratch directory (its `HOME` and `TMPDIR`) and
  `/dev`'s sinks alone;
- no Mach service, so no DNS, keychain or user-database lookup. An `ssh` remote fails
  on macOS, as ssh looks its own user up first: use an HTTPS remote. Adding one from
  the page (`code.repo.add`, `code.repo.add_branch`, `code.repo.remote_branches`) is
  refused with `REMOTE_REFUSED` before any job runs, and an operator entry's clone of
  one fails;
- no shared memory, POSIX or System V, which any process of the uid could open by name
  or key, no device driver (IOKit) and no I/O Registry property, such as the host's
  serial number and hardware UUID. A job can still create a System V segment, which it
  can neither attach nor remove and which outlives it: macOS allows 32 on the host
  (`kern.sysv.shmmni`), so a job can use them all up. POSIX named semaphores stay
  open, as Python's `multiprocessing` locks need them: a job can open a semaphore of
  the uid whose name it knows (`multiprocessing` names its own at random);
- no signal to, process information about, task port of (what a debugger or `ps` uses)
  or arguments and environment of any process outside the job. The host's process
  list (pids and command names) stays visible;
- network: none, except, for a network job, the relay's port on loopback and the egress
  proxy's socket. The job shares the host's network stack, so the server binds the relay
  a free port for each job and hands the socket over; any local process can reach that
  port while the job runs, and the proxy gives it no more than the job. macOS caps the
  relay's listen backlog at `kern.ipc.somaxconn` (128), so a burst of up to that many
  connections beyond the 32 bridges waits in the backlog, and one past it waits on
  TCP's retries;
- rlimits: CPU time and file size as on Linux. macOS counts RLIMIT_NPROC per uid across
  the host, so the launcher sets it, soft and hard, to `LOOM_CODE_SANDBOX_MAX_PIDS`
  processes (threads do not count) beyond what the uid runs when the job starts, but
  at most half of what the uid's limit leaves it, so a fork bomb, or several jobs at
  once, leaves the server and the operator's session room to fork. That limit is the
  server's soft RLIMIT_NPROC, which fork checks, no higher than `kern.maxprocperuid`
  (`launchctl limit maxproc` shows what launchd gives a server it starts, such as 6000
  soft and 9000 hard). A
  job that would get fewer than 64 (or fewer than the setting, when it is lower) is
  refused with exit 126. Processes of the uid that end meanwhile give the job more.
  macOS refuses to lower RLIMIT_DATA and RLIMIT_AS, so a job's memory is not bounded;
- when the job's command exits, the launcher kills every other process left in its
  process group, and the timeout kills the group. A process that left the group
  (`setsid`) outlives the job, still under the profile: no pid namespace ends it, and
  none ends the job if the server dies.

Every git a repository job runs reads no system or global git config and allows only
the `https` and `ssh` transports (`protocol.allow=never`); `ext::` and `file://` are
refused, so are URL rewrites. The entry's access token reaches only its clone, its
fetches and the C/C++ tier's `git submodule update`, never a build or `go mod
download`, and git sends it only to URLs under the remote's owner
(`https://host/owner/`; the whole host for a remote with no owner path). Inside the
sandbox an `ssh` remote has no host SSH key: use an HTTPS remote with an access token.

The sandbox's egress proxy connects to the remote itself and is not chained through an
operator's proxy: a host that runs the sandbox runs no network git while
`LOOM_CODE_GIT_PROXY_URL` is set ([git through a forward proxy](#git-through-a-forward-proxy)).

**Which stacks run the sandbox.** The blue/green colours `redeploy.sh` deploys
(`dev/docker-compose.colour.yml`) set the container options below. The other Compose
files (`compose.yaml`, `dev/docker-compose.cloud.yml`) do not: an
AppArmor profile the host has not loaded stops a container from starting, so they keep
Docker's defaults. When the sandbox probe fails, jobs may run without it, skip work
or be refused, depending on the repository type and sandbox policy (see _Without the
sandbox_). To run it there, once the host has the profile:

- copy the colour file's `security_opt` block and its `pids_limit` (the container's
  backstop). The `seccomp=` path is relative to the project directory (the compose
  file's folder unless `--project-directory` says otherwise): `./seccomp/…` works
  for the files in `dev/`, and `compose.yaml` needs
  `./dev/seccomp/loom-repo-sandbox.json`;
- the release's standalone bundle (`loom-stack.tar.gz`) ships neither the seccomp file
  nor the AppArmor profile: take both from the same release's source tree and point
  `seccomp=` at where you put the JSON;
- `redeploy.sh` checks only the colour compose. Run `dev/apparmor_check.sh <compose file>`
  by hand before starting another stack, and the throwaway-container check below.

A source run (`make server`) has the sandbox only where the host passes the same
requirements.

**Which hosts can load the profile.** The shipped profile targets AppArmor 4.0 or later
(`abi <abi/4.0>`). Only Ubuntu 24.04 is tested, by the CI `sandbox-profile` job with
`kernel.apparmor_restrict_unprivileged_userns=1`; Debian 13's 4.x parser accepts the
ABI, but the profile is untested there. Hosts without AppArmor, such as Docker Desktop
(on any OS) or SELinux distributions like Fedora and RHEL, cannot use the colours'
options safely: Docker ignores `apparmor=` there, so nothing replaces the `/proc` masks
that `systempaths=unconfined` drops (see _`/proc`_ below). Older parsers (Ubuntu 22.04,
Debian 12) reject the profile; those hosts can run the sandbox only with
`seccomp=unconfined` and `apparmor=unconfined` (the paragraph before _Without the
sandbox_), which lose the same `/proc` protection. The released stack runs on all of
these hosts without the sandbox.

Unless `LOOM_CODE_SANDBOX_REQUIRED` is set, every host still indexes the repositories
listed in `LOOM_CODE_REPOS_JSON`; only repositories added from the page need the
sandbox, or `LOOM_CODE_SELF_SERVICE_GIT_UNSANDBOXED` for their parser tier alone.
_Without the sandbox_ says what that runs, and the
[quickstart](../getting-started/quickstart.md#optional-index-a-repository-on-the-released-stack)
has the released stack's commands.

**Requirements.** On Linux, `bwrap` and `prlimit` (util-linux) on `PATH` (the image has
both) and unprivileged user namespaces; util-linux's `choom` is optional (the OOM score
above); macOS needs nothing. Docker's defaults block bwrap three ways, and the colour
compose relaxes each as narrowly as it can:

```yaml
security_opt:
  - seccomp=./seccomp/loom-repo-sandbox.json
  - apparmor=loom-repo-sandbox
  - systempaths=unconfined
```

- **seccomp.** Docker's default profile allows `clone` with namespace flags, `unshare`,
  `mount` and `umount2` only to a container with `CAP_SYS_ADMIN`, and `pivot_root` to no
  container. `dev/seccomp/loom-repo-sandbox.json` is Docker's default profile
  (moby/profiles `seccomp/v0.2.3`, the one Docker 29 ships) plus one rule allowing those
  five to every process in the container; bwrap needs all of them. Inside the sandbox,
  Loom's own filter refuses the job `unshare`, `mount`, `umount2`, `pivot_root` and a
  `clone` with `CLONE_NEWUSER`. A `clone` asking for any other new namespace passes the
  filter and fails for want of a capability, since bwrap runs the job with
  `--cap-drop ALL`.
- **AppArmor.** `docker-default` has `deny mount`. `apparmor=unconfined` does not help
  on hosts that restrict unprivileged user namespaces (Ubuntu 23.10 and later,
  `kernel.apparmor_restrict_unprivileged_userns=1`): there an unconfined process that
  creates a user namespace is moved into the `unprivileged_userns` profile, which
  refuses the mounts. In `deploy/apparmor/loom-repo-sandbox` every process in the
  container runs under `docker-default`, renamed, with `deny mount` kept and, on ABI
  4.0, no `userns` rule, so user namespaces are refused. Only an exec of
  `/usr/bin/bwrap` moves into the child profile `loom-repo-sandbox//bwrap`, which is the
  same plus `userns, mount, pivot_root`. bwrap and everything it starts stay in the
  child profile, so a repository job is allowed those by AppArmor and refused them by
  Loom's seccomp filter above. The boundary is the exec of bwrap: the server and the
  tools it runs outside the sandbox cannot unshare or mount, but any process in the
  container that can exec `/usr/bin/bwrap` can create user namespaces and mount inside
  them, without Loom's filter.
- **`/proc`.** Docker masks paths under `/proc` and `/sys`, and the kernel then refuses
  the fresh procfs mount the sandbox makes; `systempaths=unconfined` unmasks them. That
  also drops the read-only mounts over `/proc/sys`, `/proc/sysrq-trigger`, `/proc/irq`,
  `/proc/bus` and `/proc/fs`, and the masks over `/proc/kcore`, `/proc/keys`,
  `/sys/firmware` and the rest. In both profiles the `docker-default` rules still refuse
  writes to `/proc/sys`, `sysrq-trigger` and the other system files under `/proc` and
  `/sys`, and any access to `kcore` and `/sys/firmware`. On a host without AppArmor,
  Docker ignores the `apparmor=` option and nothing takes the mounts' place, so
  `redeploy.sh` refuses such a host.

**`--disable-userns`.** The child profile keeps `docker-default`'s `/proc/sys` write
denials, which refuse the sysctl write bwrap's `--disable-userns` makes. An allow rule
cannot override a deny, and narrowing the deny globs for both forms the path can take
would make them hard to review. So under this profile, production included, the probe is
expected to see bwrap name `max_user_namespaces`, log it at INFO and run bwrap without
the flag; Loom's filter refuses new user namespaces on its own. Any other probe failure
is logged at WARNING and leaves the sandbox off.

**Loading the profile.** Load it on the Docker host once; `/etc/apparmor.d` is loaded
again at every boot:

```bash
sudo install -m644 deploy/apparmor/loom-repo-sandbox /etc/apparmor.d/loom-repo-sandbox
sudo apparmor_parser -r -W /etc/apparmor.d/loom-repo-sandbox
```

**Checking it.** `apparmor_parser -Q -K` accepts the profile, but whether bwrap runs
under it is known only once a host has loaded it. CI is where that first happens: the
`sandbox-profile` job in `.github/workflows/docker-smoke.yml` loads the profile on
Ubuntu 24.04 with `kernel.apparmor_restrict_unprivileged_userns=1` left on and runs the
probe and the hostile suite in the production image with the colours' options. On a
deploy host, check it in a throwaway container from the build about to be deployed, not
the serving one (`True` means the sandbox runs):

```bash
docker build -q -t loom:sandbox-check .
docker run --rm --network none --user loom -w /app --entrypoint python \
  --security-opt seccomp=dev/seccomp/loom-repo-sandbox.json \
  --security-opt apparmor=loom-repo-sandbox --security-opt systempaths=unconfined \
  loom:sandbox-check -c 'from server.code.app.index import sandbox as s; print(s.sandbox_available())'
docker image rm loom:sandbox-check
```

**What `redeploy.sh` checks.** Before building a colour it stops when the profile is
not loaded, and on a host without AppArmor. After the new colour starts, and before the
proxy is swapped to it, `dev/sandbox_probe.sh` runs the same probe in each of the
colour's containers that runs under the profile (`loom-<colour>` and
`loom-<colour>-workers`). When one fails, or cannot be inspected, it prints why, removes
the new colour's containers and exits with the old colour still serving. Removed, not
stopped: the build already replaced the previous build in that colour, so it is no
rollback target, and its workers cannot take the lease and run jobs unsandboxed. That is
the first check of the real profile on a deploy that skipped the one above.

**Requiring the sandbox.** The probe gates the swap, but the new workers start before
it and may take the supervisor lease (on a first deploy, or when the old lease is free)
and start repository jobs. `LOOM_CODE_SANDBOX_REQUIRED=true`, which the colours set,
closes that window: where the sandbox cannot run, no repository job (clone, fetch,
dependency install, compiler tier, `loom code scip-full`'s harness) runs as a plain
process. The ingest pass and the compiler tiers skip every entry, operator ones
included, and name the skip on the pass note; `loom code scip-full` exits 1; any job
that still reaches the runner fails with `SandboxRequiredError`. `/v1/health` reports
`repo_jobs_unsandboxed` as an error. `loom code init`'s first bare clone is the
worker's clone, a repository job like the rest: it exits 1 with the refusal too.

**Turning it off.** To run the colours without the sandbox again, remove both the
`security_opt` block and `LOOM_CODE_SANDBOX_REQUIRED` from both services in
`dev/docker-compose.colour.yml`, then redeploy. Removing only `security_opt` leaves
every repository job refused and `/v1/health` degraded.

No `no-new-privileges`: under it the kernel refuses the exec transition into the child
profile, and bwrap would not start. The image's setuid binaries (`su`, `mount`,
`passwd` and the like) therefore still work in the container, as under Docker's
defaults; the profile's rules, not the read-only mounts, keep them off `/proc/sys`.

These options still weaken the container's own confinement: seccomp lets every process
in the container make the five calls (outside bwrap, AppArmor and the missing
`CAP_SYS_ADMIN` still refuse them); AppArmor lets bwrap and what it runs create user
namespaces and mount inside them, and any process that can exec bwrap gets that, a
repository job excepted (Loom's filter); and `/proc` and `/sys` rely on the profile's
rules instead of Docker's masks. Weigh that against running repository code without the
sandbox. `seccomp=unconfined` and `apparmor=unconfined` also work where the host does not
restrict user namespaces, but they drop the whole profile.

**Without the sandbox** Loom probes once per process, logs a warning and reports
`repo_jobs_unsandboxed` in `/v1/health` and `loom doctor`. With no repository configured
and no `LOOM_CODE_SANDBOX_REQUIRED`, `loom doctor` prints the probe's warning and lists
no problem, and a server process probes only when it serves an add from the page. Until
then its `/v1/health` says nothing of the sandbox, so after a refused add replicas
differ, and the Repositories page offers the add whenever one that has not probed
answers. With `LOOM_CODE_SANDBOX_REQUIRED=true` every repository job is refused (above).
Otherwise:

- operator repositories (`LOOM_CODE_REPOS_JSON`) keep every tier, and their build steps
  run as plain processes on the host, as before;
- self-registered repositories whose remote is a network URL are not cloned or fetched
  and get no compiler tier: without the egress proxy nothing would vet the hosts and
  ports a job connects to. The ingest pass note and `workers.status` name the skip; the
  entry resumes once the sandbox is available;
- self-registered repositories on a local path keep the parser tier and the static
  compiler tiers but get no build-based tier (C/C++);
- adding a repository or a branch from the page is refused with `SANDBOX_UNAVAILABLE`.

**Self-registered repositories without the sandbox.**
`LOOM_CODE_SELF_SERVICE_GIT_UNSANDBOXED=true` changes the second and the last item on a
host that cannot run the sandbox. `code.repo.remote_branches`, `code.repo.add` and
`code.repo.add_branch` are no longer refused for the missing sandbox, and the ingest pass
and history reads clone and fetch a self-registered repository whose remote is a network
URL, so it gets the parser tier. It still gets no compiler tier, build-based or static:
their dependency installs, module downloads and submodule fetches would run without the
egress proxy too. `workers.status` names the skip.

The git jobs this allows (`ls-remote`, the bare clone, fetches) run as plain processes.
They run no repository code: a clone or a fetch transfers objects and refs, never hooks
or configuration, the mirror is bare, and git reads no system or global configuration.
Nothing vets where they connect. Git reaches the host and port the remote names and a
host that one redirects to, private and link-local addresses included, and an `ssh`
remote runs `ssh` with the server's `HOME` and the keys in it. Whoever names a remote
therefore chooses what the server connects to, so Loom refuses to load the setting unless
`LOOM_CODE_SELF_SERVICE_PLATFORM_ADMIN_ONLY=true` leaves those three ops to platform
admins ([self-service repositories](../features/code-index/repositories.md#self-service-repositories)).
With auth off that rule passes a call that carries no principal, so the setting is
refused as well there (`LOOM_AUTH_REQUIRED=false` or
`LOOM_IDENTITY_PROVIDER=single-user`). It is refused with `LOOM_MCP_AUTH_MODE=open` too,
where such a call can arrive with auth on: the rule refuses it, and the setting still
needs every caller authenticated. It is also refused together with
`LOOM_CODE_SANDBOX_REQUIRED=true`, under which no repository job runs as a plain process.

Where `LOOM_CODE_GIT_PROXY_URL` is set, those git jobs connect to the operator's proxy
alone: it decides what they reach, and an `ssh` remote is refused
([git through a forward proxy](#git-through-a-forward-proxy)). The rules for loading the
setting stay as they are.

The setting also resumes the git jobs of entries that members added before
`LOOM_CODE_SELF_SERVICE_PLATFORM_ADMIN_ONLY` was set. They keep the remotes their adders
named and are cloned and fetched the same way. Before turning it on, list the branches
in the registry (the active rows of `loom.code_repos` whose `row_kind` is not `access`;
`code.repos` is caller-filtered and can include request-only metadata) and have those a
platform admin would not add removed with `code.repo.remove`.

`/v1/health` and `loom doctor` keep reporting `repo_jobs_unsandboxed` as a warning, with
a message that names the setting. The dashboard reads that report, not the setting, and
offers no **Add repository** or **Add branch** while it stands: call `code.repo.add` and
`code.repo.add_branch` directly.

The report is `info`, not a warning, on a deployment where git is the only repository
job a background worker runs and it reaches nothing directly:
`LOOM_CODE_SELF_SERVICE_GIT_UNSANDBOXED` and `LOOM_CODE_GIT_PROXY_URL` are set, and
every compiler-tier worker is switched off (`LOOM_CODE_SCIP_DELTA_ENABLED`,
`LOOM_CODE_SCIP_TS_DELTA_ENABLED`, `LOOM_CODE_SCIP_PY_DELTA_ENABLED`,
`LOOM_CODE_SCIP_GO_DELTA_ENABLED` and `LOOM_CODE_SCIP_FULL_ENABLED`). No background job
then installs dependencies, downloads modules or builds on the host, for an operator's
repository or a local mirror either, and clone and fetch connect only to the operator's
proxy. The switches stop the workers, not a command: `loom code scip-full`, run by
hand, still runs an operator repository's build on the host as a plain process, and the
report says so. The dashboard's banner lists warnings and errors, so it no longer shows
the report there; `/v1/health` and `loom doctor` still list it, and the Repositories
page still offers no add. Switching a compiler-tier worker on makes it a warning again.

Each Go entry has its own module cache under `LOOM_CODE_SCIP_GO_MODCACHE`
(`<root>/<org>/<namespace>`): `go` does not re-check the sums of modules already in its
cache, so a cache one repository's job wrote is never another's.

### Git through a forward proxy

A deployment whose pods reach git remotes only through a forward proxy sets
`LOOM_CODE_GIT_PROXY_URL`. Every network git of the code index then connects through
that proxy: a mirror's clone, fetch and `ls-remote`, the `ls-remote` before an add, and
a checkout's `git submodule update`, in the workers and in every serving process, which
keep mirrors of their own. While the setting is set git never connects directly: a job
that cannot go through the proxy is refused. This holds with git 2.31 or later: Loom
hands git these settings through its environment (`GIT_CONFIG_COUNT`), and an older git
reads none of them, the proxy included.

| Setting                           | Meaning                                                                                             |
| --------------------------------- | --------------------------------------------------------------------------------------------------- |
| `LOOM_CODE_GIT_PROXY_URL`         | the proxy, `http://host:port` or `https://host:port`: the port named, no credentials, path or query |
| `LOOM_CODE_GIT_PROXY_TOKEN_FILE`  | a file holding the proxy password, read again for every git job, so a rotated token is taken up     |
| `LOOM_CODE_GIT_PROXY_CA_FILE`     | a PEM bundle git verifies the remotes with through the proxy                                        |
| `LOOM_CODE_GIT_PROXY_TLS_CA_FILE` | a PEM bundle git verifies an `https://` proxy's own certificate with                                |
| `LOOM_CODE_GIT_PROXY_IDENTITY`    | the proxy user of an entry that names no `git_proxy_identity`                                       |

The other four need the first, the proxy's own bundle an `https://` one, and a value
that does not fit is refused when the settings load.

**What the proxy receives.** Git opens `CONNECT <remote host>:443` with
`Proxy-Authorization: Basic` on its first request: the user is the entry's identity, the
password the file's content (empty without a file). No request comes without them. The
entry's access token goes to the remote, inside the tunnel, never to the proxy. A proxy
that terminates TLS for a remote can then decide, by the identity, which repository a
job reaches and with which credential. An `http://` proxy URL sends the identity and the
token to the proxy in clear on every job: use one only over a path you trust, or give
the proxy an `https://` URL, which git verifies before it sends them (_The CA bundles_
below).

**The identity.** An entry presents its own `git_proxy_identity`, else
`LOOM_CODE_GIT_PROXY_IDENTITY`: letters, digits and `. _ ~ @ -`, at most 128 characters.
An operator entry names it in `LOOM_CODE_REPOS_JSON`; an entry with a malformed one is
skipped. `code.repo.add` and `code.repo.remote_branches` take it from a platform admin
only: the caller `LOOM_CODE_SELF_SERVICE_PLATFORM_ADMIN_ONLY` asks for, with or without
that setting. A branch added with `code.repo.add_branch` inherits it, and adding one to
such an index takes a platform admin too. Branches of one repository share a mirror: the
ingest pass fetches them in one negotiation only where remote, token and identity are
the same, and each host's own fetch round fetches the mirror as its first entry.

**Repositories added with `code.repo.add`.** The proxy is used where repository jobs
run as plain processes, and there `code.repo.remote_branches`, `code.repo.add` and
`code.repo.add_branch` answer `SANDBOX_UNAVAILABLE` unless
`LOOM_CODE_SELF_SERVICE_GIT_UNSANDBOXED` is set (_Self-registered repositories without
the sandbox_). With it, the `ls-remote` of those ops and the entry's clone and fetches
go through the proxy under the entry's identity, so the proxy decides which host they
reach. An entry in `LOOM_CODE_REPOS_JSON` needs no such setting.

**The password.** It is in the environment of the one git process that uses it, read
from the file for that job: not in an argument, a remote URL, a stored git config, a
build's environment or a sandboxed job. Loom masks it in what git prints (as the file
holds it, URL- or form-encoded, and base64-encoded, the header's Basic pair whole)
before that output is logged or recorded. That keeps it out of a build's sight, not
out of its reach: on a host that uses the proxy, repository jobs are plain processes,
so a compiler tier's build runs as Loom's user and can read the token file. Run
compiler tiers there only for repositories you trust.

**The CA bundles.** There are three.
`LOOM_CODE_GIT_CA_FILE` (above) is git's `http.sslCAInfo` for the remotes with no proxy,
and through the proxy while `LOOM_CODE_GIT_PROXY_CA_FILE` is unset. The proxy's own
certificate is always `LOOM_CODE_GIT_PROXY_TLS_CA_FILE`, never one of the other two.
`LOOM_CODE_GIT_PROXY_TLS_CA_FILE` is git's `http.proxySSLCAInfo` (in git
since release 2.27, older than the git every repository job already needs): the bundle
git verifies an `https://` proxy's own certificate with, before it sends the identity
and the token. Without it git checks the proxy against its default roots, so a proxy
whose certificate comes from an authority of your own needs it. The certificate must
also name the host the URL spells, as a DNS name or, for an address, as an IP address:
git checks the name as well as the authority.
`LOOM_CODE_GIT_PROXY_CA_FILE` is git's `http.sslCAInfo`, which replaces git's default
roots for the remotes of these jobs: it must hold every authority the remotes present
through the proxy, the proxy's own for a remote whose TLS it terminates and the public
roots for a remote it tunnels untouched. Loom reads neither file: git does, and a path
that names no file fails the job there.

A certificate git cannot verify fails the job in git's own words, the same for the
proxy's certificate and a remote's (`SSL certificate problem: unable to get local issuer
certificate` with one TLS library; the wording is the library's). A certificate that
names another host fails the same way, in other words of the library. When it is the
proxy's, git ends the connection before its first request, so neither the identity nor
the token leaves. A fetch records git's words on the `fetch` tier, as an unclassified
error. A clone shows `git clone failed (exit 128)` with git's words in the server log,
and the `ls-remote` before an add shows `git ls-remote failed for <repository>`: check
the two bundles and the name on the proxy's certificate when an entry's first contact
fails that way.

**Refused jobs.** Each of these stops the job before any process starts, with a fixed
reason that the entry's `fetch` tier, its stage and the mirror counts in `/v1/health`
show:

- the password file cannot be read or holds no token;
- neither the entry nor `LOOM_CODE_GIT_PROXY_IDENTITY` names an identity;
- the remote is not an `https://` URL: the proxy setting carries no ssh, and a
  submodule with an ssh URL fails as a transport git does not allow;
- the host runs repository jobs in the sandbox, whose egress proxy is not chained
  through this one. `/v1/health` and `loom doctor` report `repo_git_proxy_sandboxed`:
  use the proxy where repository jobs run as plain processes (_Without the sandbox_).

A refusal by the proxy itself reads as kind `egress` on the tier
([when a tier fails](#when-a-tier-fails)), for an entry's clone as for its fetches. The
clone and the `ls-remote` before an add, which show a fixed reason in place of git's
words, name the proxy and the status it answered (`the operator's git proxy
(LOOM_CODE_GIT_PROXY_URL) refused the connection (407)`). A `407` means the proxy did
not take the identity or the token, any other answer is the proxy's own rule for them.

**What does not use it.** A compiler tier's dependency download (the TypeScript package
install, the Go tier's `go mod download`) runs repository code, so it gets neither the
proxy nor its password and connects as before. Loom's HTTP clients (the GitHub API for
PR history and fork lookups, issuer keys, document sources) do not read these settings.

[Kubernetes](./kubernetes.md#git-through-a-forward-proxy) shows the mounts for the
token and the CA bundles.

### Mirror housekeeping

Each serving process runs `git gc --no-prune` on its host's mirrors every
`LOOM_CODE_MIRROR_GC_INTERVAL_H` (low CPU and IO priority, only with room for a second
copy plus `LOOM_CODE_MIRROR_GC_MARGIN_GB`, 5 GB by default; without it the gc waits
another interval and logs a warning), and sweeps `LOOM_CODE_REPOS_ROOT` of the mirrors,
`checkout-*` trees and mirror lock files no active entry names, so a removed repository leaves
every host, not only the one `code.repo.remove` reached. A workers pod under the Postgres
authority also sweeps those of the entries another pod owns ([entry shards](#entry-shards)).
Between those gcs, a mirror or checkout with more than `LOOM_CODE_MIRROR_GC_PACK_LIMIT`
(500 by default) packs a gc may rewrite gets `git repack -d -l --geometric=2`, which
merges the small packs its fetches write and leaves the large one, under the same room
check as the gc (without room it logs a warning and tries again next round). The
`loom.host.disk.free_bytes` / `loom.host.disk.total_bytes` gauges are the disk alarm's input.

## Measured coverage

A repository whose CI runs an instrumented build with per-test line coverage can feed the
test map with what each test executed, not only what it names. The import reads the
newest complete run from the ClickHouse server that holds the CI's `checks_coverage_lines`
and `checks` tables, in `LOOM_CODE_COVERAGE_SHARDS` slices by file hash. One
slice must fit that server's per-query memory. A server with an hourly quota per statement
shape must also take a whole import (two statements per slice) plus a retry. A public
playground allows 100 statements per shape per hour; the default 16 slices use 16 of each,
so a dry run and a real run fit in the same hour.

It writes:

- one `code_test_map` row per (source file, test), `method = coverage`, when the test
  executed a line at most `LOOM_CODE_COVERAGE_SPECIFIC_MAX_TESTS` tests reach (a line every
  query runs names no test); `confidence` falls with how many tests share the pair's most
  specific line, and `evidence` holds the run's commit and the specific line ranges;
- one `code_coverage_files` row per source file with every range any test executed, so
  `code.coverage_claim` can tell "executed by many tests" from "executed by none".

Rows the newest run no longer has are tombstoned, and only after every slice was read.
`code.coverage_claim` ranks a verified measured row as `executed`, above every other tier,
when its ranges meet the subject's span. Verified measurements for every source file at
the current repository watermark can establish that no test executed the subject, with
the evidence in `measured`.

Test names can be repository-relative file paths or pytest node IDs such as
`tests/test_example.py::TestExample::test_value[param]|run`. The import removes the
function, class, parameter and setup/run/teardown context suffixes and leading `./`, then
requires the test file to exist in the namespace's live index. Paths relative to the
integration or query test directory also resolve through those layouts. Contexts that
map to one source/test-file pair contribute their union of executed lines; overlapping
lines count once, and the pair keeps its strongest measured specificity score.

The source must expose the per-test line records in `checks_coverage_lines` and each
run's commit in `checks`; a coverage database or JSON report needs conversion to those
tables. Re-run `loom code coverage-import --namespace <namespace> --dry-run` to check
`unmapped_tests`, then import without `--dry-run` to rebuild stored pairs from the run.
Updating the server alone does not rebuild imported coverage.

```bash
LOOM_CODE_COVERAGE_SOURCE_URL=https://<coverage server>
LOOM_CODE_COVERAGE_SOURCE_USER=<reader>
LOOM_CODE_COVERAGE_NAMESPACES=<namespace>[,<namespace>]
loom code coverage-import --namespace <namespace> --dry-run   # counts only, writes nothing
loom code coverage-import --namespace <namespace>
LOOM_CODE_COVERAGE_IMPORT_ENABLED=true                         # then daily, in the workers
```

### Coverage freshness

Line ranges describe the source measured by their run. A coverage row supports current
execution claims only when its commit matches the source file's `indexed_commit` and the
namespace has a `git_head` watermark. A symbol's selected spans must carry the same
indexing commit; missing or inverted line extents and lagging compiler metadata remain
unverified.
A missing symbol extent never expands to whole-file execution. The measured
test must also remain live at the matching indexing commit before its pair counts as
`executed`. An unchanged file keeps its indexing commit when the repository advances,
so advancing the head alone does not invalidate positive evidence.

Other coverage rows remain file associations with method `coverage_history`, tier
`file_reference`, and evidence marked `unverified`. Their old line numbers are never
intersected with current symbol spans. These rows alone produce verdict `unknown`.
Independent strong evidence can still establish `covered_by`.

`measured.freshness` is `verified`, `partial`, or `unverified`. Its `files` dictionary
reports each measurement commit, indexing commit, selected `symbol_commits`, and
freshness. `commits` lists all measurement commits; `commit` is empty when they differ.
`paths` and `hits` include only
verified measurements. `unverified_paths` names measurements without matching identity;
`unmeasured_paths` names source files absent from the import. A partial or unverified
measurement cannot establish that the current subject was not executed. A negative also
requires `run_current: true`: all measurement commits match `index_commit`, the current
repository watermark. Tests added after an older run could execute an unchanged source.

Different commits do not prove different file contents. The serving read compares commit
identities without reading historical repository objects, so an unchanged file measured
at another commit can remain unverified. Missing identity metadata also remains
unverified. Matching measurement, source, symbol-span, and test indexing commits verify
line evidence. The import retains historical evidence until a complete run replaces it.

## Another branch

A namespace follows one branch, and a branch is indexed only when an entry names it. Add
an entry with the same `repo` and a different `namespace` and `git_branch`; it shares the
bare clone. Set `embed_reuse_from` to the main branch's namespace so identical chunks
reuse embeddings, whether they are embedded during the index or later by `--phase embed`
and `code_embed_recovery`. Then run `loom code init` and `loom code backfill` for the new
namespace, as for the first index.

A branch added from the Repositories page (`code.repo.add_branch`) needs none of this: its
registry row records the namespace it was added from (`base_namespace`), which is its
`embed_reuse_from`. A branch whose row records no base namespace embeds every chunk.

## Repairs

`loom code reconcile --namespace NS` lists indexed paths whose chunks predate their last
change at the branch head; `--heal` re-ingests them without moving the watermark, then
re-resolves the dependents of what it healed the way a commit does. It records each batch
of `LOOM_CODE_RECONCILE_HEAL_PER_PASS` paths in the `dependents_owed` row before it
heals them, as a reconciliation does, so a run stopped between a heal and that step, or
whose step fails, leaves them for the next `--heal` or reconciliation, which runs the step
even with nothing stale. It exits 1 when that step fails. Paths past the step's cap wait
in `dependents_pending` for the worker's next reconcile, which drains them
(`LOOM_CODE_RECONCILE_ENABLED`).

**After an extractor change.** The code of the modules in `EXTRACTOR_MODULES`
(`server/code/domain/extract/extractor_stamp.py`) and the grammar versions form the
index's version stamp. The stamp hashes code tokens only; comment and docstring edits do
not move it. When a deploy moves the stamp, `code_ingest` re-derives the live files of
every namespace in the language families the change touches,
`LOOM_CODE_EXTRACTOR_RECHUNK_PER_PASS` files per pass, and runs only the stages (chunk,
symbol, edge, guard) whose stamp moved. A move of the symbol stage takes a second walk
over the same files for the edge and guard stages, which re-resolves their calls without
writing chunks or embedding for a file unchanged since its last ingest, before the stamp
completes. `code.index_status` shows progress
in its `extractor_stamp*` state keys. On a large index this takes hours.

**After a change outside the stamp** (a language lane, a facet, a new file type),
existing rows are not healed automatically. Re-ingest the affected paths at the
namespace's own watermark:

```bash
HEAD=$(docker exec loom-workers loom code stats --namespace "$NS" | awk '$1 == "git_head" {print $2}')
git --git-dir var/code_repos/<name>.git ls-tree -r --name-only "$HEAD" | grep -E '\.(sql|sh)$' > /tmp/$NS-paths.txt
docker cp /tmp/$NS-paths.txt loom-workers:/tmp/
docker exec loom-workers loom code backfill --namespace "$NS" --commit "$HEAD" --no-fetch --embed \
  --paths-file /tmp/$NS-paths.txt
```

`--paths-file` is repair mode: it re-ingests only the listed paths and leaves the
watermark alone. Files whose content is unchanged keep their chunks and embeddings;
symbols, facets and edges are re-derived. Add `--edges-second-pass` when many files gained
symbols at once.

**After the doc rows (migration 234).** `code_chunks.doc_lines` is the 1-indexed rows of a
chunk's `content` that hold the unit's doc comment: the copy the chunker writes ahead of
the declaration, and the copy the source keeps inside the chunk, whose rows the parser
puts on the symbol, and for a lane chunk (Ruby and the other languages the lane
chunker cuts) the comment run it attached above the unit. `code.calibrate` samples the opening chunk and removes its doc by
those rows. The change to the parser that reports the rows (`treesitter.py`) moves every
extractor stage's stamp, so the worker re-derives symbols, edges, caller guards and chunks,
and fills the rows, by re-ingesting `LOOM_CODE_EXTRACTOR_RECHUNK_PER_PASS` live paths per
pass, including paths whose content is unchanged; on a large C++ index the edges take
longest. A chunk row is
content-addressed and converges onto the same `chunk_id` as a new version. Nothing is
re-embedded for a chunk whose text did not move. `code.index_status` shows the pass in its
`extractor_stamp*` state keys; a large index takes hours.

Two cases it does not cover, and the re-index for each: a namespace whose recorded
`extractor_stamp` is empty (the worker records a first observation and never heals it),
and an index nothing re-ingests (`LOOM_CODE_EXTRACTOR_RECHUNK_ENABLED=false`, or an entry
another Loom instance indexes). Re-ingest at the namespace's own watermark:

```bash
HEAD=$(docker exec loom-workers loom code stats --namespace "$NS" | awk '$1 == "git_head" {print $2}')
git --git-dir var/code_repos/<name>.git ls-tree -r --name-only "$HEAD" > /tmp/$NS-paths.txt
docker cp /tmp/$NS-paths.txt loom-workers:/tmp/
docker exec loom-workers loom code backfill --namespace "$NS" --commit "$HEAD" --no-fetch --embed \
  --paths-file /tmp/$NS-paths.txt
```

Until the column is filled, a chunk holds `[]`. A unit whose doc the chunker wrote ahead
of the body still gives up that copy, which is arithmetic on the chunk's own text; a unit
whose doc stands inside the chunk behind other text is refused, so the drawn probe set is
smaller, and a namespace left below the sampler's twenty usable pairs
(`MIN_NAMESPACE_PROBES`) calibrates on the fixed corpus, as does one whose distractors
score as close as most of its answers. The answer says which:
`code.calibrate` returns `probe_source` as `namespace` or `fixture`. A `fixture` answer on
a large namespace can mean its doc rows still need backfilling; fewer than twenty
documented functions outside test files gives the same answer, and so do probes that do
not separate, for which the server logs `probes do not separate` with the distractor and
answer percentiles.

The migration adds the column to `loom.code_chunks`. Apply the same column addition to
every existing full chunk table mapped through `LOOM_CODE_VECTOR_TABLES` before starting
the upgraded API or workers. Ordinary ingest writes `doc_lines` to those tables, and
`code.calibrate` reads it from them. `loom code reembed` copies the column with the full
chunk row when writing a second embedding label.

```sql
ALTER TABLE <table> ADD COLUMN IF NOT EXISTS doc_lines Array(UInt32) DEFAULT [];
```

The `loom code vector-twin` command fills the prefix shortlist with a narrower row
containing the vector prefix and lookup fields. That table layout has neither `doc_lines`
nor `context_text` and needs no column addition.

**After upgrading to a build with a new language lane**, the files of that language
indexed before it are still text rows. `--languages LANG[,LANG]` (`csharp`, `php`,
`kotlin`, `swift`) is repair mode over every file of those languages under the entry's
`path_prefixes` at the tip, listed from the commit, with the edge second pass over them
(`--no-edges-second-pass` declines it). Every re-read chunk is new, so pass `--embed`:
without it the chunks are stubs until `--phase embed` runs. Run it once per namespace:

```bash
docker exec loom-workers loom code backfill --namespace "$NS" --languages csharp --embed
```

`code.coverage` lists such a language as "(not re-read yet)" in `text_languages` until
then. A text row of a file outside the prefixes is not re-read, and it stays listed until
the file is retired. Any other value, or a lane this build has no parser for, exits 2,
and the flag is not taken with `--paths-file`, `--limit` or `--contract-facets`.

**JVM files after an upgrade.** Some builds change what the index reads from Java and
Kotlin files outside the stamp: files indexed before such a build keep the rows of their
earlier read, only a later commit's re-read reaches some of them, and `code.coverage` and
the Health tab show no state for it. Once every replica runs such a build, re-read them
once per namespace at the namespace's watermark:

```bash
HEAD=$(docker exec loom-workers loom code stats --namespace "$NS" | awk '$1 == "git_head" {print $2}')
git --git-dir var/code_repos/<name>.git ls-tree -r --name-only "$HEAD" | grep -E '\.(java|kt|kts)$' > /tmp/$NS-jvm.txt
docker cp /tmp/$NS-jvm.txt loom-workers:/tmp/
docker exec loom-workers loom code backfill --namespace "$NS" --commit "$HEAD" --no-fetch --embed \
  --paths-file /tmp/$NS-jvm.txt
```

One run of this step after the newest build that owes it covers every earlier one. No
answer shows whether it ran; when unsure, run it again, which is harmless. A build that
resolves JVM imports owes this step: Java and Kotlin files indexed before it keep their
earlier include edges. A build that reads Java annotation routes owes this step: until
then a Java file indexed before the build holds no route, and `cross_repo.keys` is 0 on
its handlers. A build that reads Java inheritance owes this step for Java inheritance; when
the Kotlin files were already re-read after the newest build that resolves JVM imports,
`grep -E '\.java$'` suffices. A Java class that lists its base under `code.symbol`'s
`hierarchy.supertypes` does not show that the step ran: the worker also writes a class's
inheritance when a commit changes its file, and may write it when a commit elsewhere adds
or removes a definition of a name the file's calls use, because the worker then derives the
file's edges again. Until the run, `code.callers` on a Java override answers `lower_bound`
with `dispatch_seeds_missing`; that cause also stays after it on an override whose base the
index does not find, so it does not show whether the run happened either.

**Contract facts.** The [contract facts](../architecture/code-index-architecture.md#contract-facets)
that tie a call in one repository to what another defines or publishes (HTTP client
calls, IDL definitions and references, package manifests and imports) are outside the
stamp too: a file gets them when it is next ingested. Once every replica runs a build
that extracts them, run this once per namespace:

```bash
docker exec loom-workers loom code backfill --namespace "$NS" --commit "$HEAD" --no-fetch \
  --contract-facets
```

`--contract-facets` is repair mode over every file at the commit that can state a
contract fact (TypeScript, JavaScript, Vue, Svelte, Astro, Angular template, Python, Go,
protobuf, Thrift and GraphQL files, `package.json`, `pyproject.toml` and `go.mod`). It
then retires the contract facts of the files the index no longer holds, and prints how
many. Those are rows left at a path that no longer exists by a build that does not
maintain the table, which deletes or renames a file without them. The step skips a path
whose newest row is younger than twice `LOOM_CODE_INGEST_MAX_PASS_SECONDS`: a file the
worker is ingesting meanwhile writes its contract facts before its file row. A read or
write of this step that fails is printed on stderr and counted among the run's errors,
and the run still records its pass; run it again to retire the rest. The run
leaves the watermark and the cursor alone, and refuses `--paths-file`, `--limit` and
`--languages` (exit 2). After a rollback, run it again once the newer build serves.

The optional lanes are switched by settings; after turning one on, run the repair over
the matching paths:

| Setting                           | Default | Lane                                                                                |
| --------------------------------- | ------- | ----------------------------------------------------------------------------------- |
| `LOOM_CODE_SQL_STATEMENT_RECORDS` | off     | `.sql` files as one `statement` symbol per statement, with dialect and table facets |
| `LOOM_CODE_SHELL_ISLANDS`         | off     | SQL issued from shell scripts as statement records                                  |
| `LOOM_CODE_PY_SQL_ISLANDS`        | off     | SQL strings in Python calls as statement records                                    |
| `LOOM_CODE_HOST_ISLANDS`          | off     | CI workflows, Dockerfiles and Makefiles: jobs, stages and targets as symbols        |

`scripts/ops/code_edge_audit.py` is a read-only census of the parser-tier call graph's
two silent holes (declined call sites whose callee now has a definition, and low-grade
edges whose target is gone); run it with `LOOM_BACKGROUND_WORKERS=off` against a staging
copy.

## Maintenance commands

| Command                                      | Does                                                                                                                                                                                                                                                                                                                    |
| -------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `loom code compact [--table T] [--apply]`    | measures, and with `--apply` runs, `OPTIMIZE … FINAL` on a code vector table once its physical copies per key reach `LOOM_CODE_COMPACT_MIN_RATIO` (1.5), and waits for the merge; bulk passes do it themselves after `LOOM_CODE_COMPACT_AFTER_BULK_ROWS` rows ([maintenance](./maintenance.md#compaction-and-optimize)) |
| `loom code warm <questions.txt>`             | asks each question once to populate shared `code.ask` answers (text lines or JSONL with `question`); a valid answer hit avoids fresh synthesis, but query embedding can still cost                                                                                                                                      |
| `loom code answers-purge`                    | retires stored `code.ask` answers; dry run until `--apply`. Normal reuse already checks the model and prompt, answer-key settings, maximum age and recorded source hashes                                                                                                                                               |
| `loom code repack`                           | rebuilds context packs for recently merged PRs in the current shape                                                                                                                                                                                                                                                     |
| `loom code crossref`                         | the SQL/shell test → implementing C++ reference pass (idempotent)                                                                                                                                                                                                                                                       |
| `loom code coverage-import [--dry-run]`      | imports the newest per-test line coverage run of the configured source into the test map ([measured coverage](#measured-coverage))                                                                                                                                                                                      |
| `loom code reembed`, `loom code vector-twin` | write a namespace's chunks under a second embedding model's label, or fill a Matryoshka-prefix twin of the vectors, inside ClickHouse; resumable                                                                                                                                                                        |
| `loom code lint-instructions`                | lists paths and `Qualified::symbol` references in `CLAUDE.md`, `AGENTS.md`, `.claude/**` and skills that no longer resolve at head, and drifted copies [`loom instructions sync`](../features/integrations/agent-instructions.md#one-source-for-every-client) wrote; `--fail-on-stale` for CI                           |
| `loom code export-matrix`                    | writes a "when this file changes, these usually change too" table from merged-PR co-change, for an instructions file                                                                                                                                                                                                    |
| `loom code export-pairs`                     | exports (query → acted-on unit, hard negatives) retrieval pairs from real traffic, for embedder or reranker tuning                                                                                                                                                                                                      |

`make bench-code-intel LOOM_BASE_URL=…` runs the code-index quality gate
(`bench/code_intel_qa.py`) against a server with real providers, for a repository that
has a gold question set; it is never run in CI, whose embedder is fake
([benchmarks](../benchmarks/running.md)).

## Rollout and shutdown

- `LOOM_MCP_CODE_TOOLS` (default off) lists the `code.*` tools on the default MCP
  toolset. The `coding` toolset lists them regardless, and HTTP and the SDKs can always
  call them, so you can evaluate an index before exposing it to chat clients.
- `LOOM_CODE_INTEL_ENABLED=false` makes every `code.*` operation but `code.repo.remove`
  and `code.repo.remove_all` return a precondition error. It also stops the coverage
  import and notify workers and the mirror host loop; every other code worker keeps its
  own switch ([workers](../reference/workers.md)).
- **Retire a repository.** A maintainer uses **Retire…** on the repository's Access tab
  (`code.repo.remove` with `confirm` set to the namespace). The registry and directory
  entries go inactive, and a resumable namespace erasure saga purges what Loom stores in
  the namespace: the index tables, search traces and outcomes, and any memories and
  documents. Copies sent to an external trace backend stay; an `erasure.request` with
  scope `namespace` erases them. The inactive registry row remains. The index purge excludes
  `code_answers`; a separate step deletes the namespace's cached answers and any answer
  in another code namespace that quoted its memories. The bare mirror is deleted when no
  other branch uses it. An operator-configured entry is retired the same way and stays
  retired on every replica while `LOOM_CODE_REPOS_JSON` lists it; remove the entry
  there. With self-service off it is refused with `REPO_FROM_CONFIG`, and the page does
  not offer it. **Retire every branch…** (`code.repo.remove_all`) retires each branch its
  confirmation names that the maintainer administers, and lists any it could not, or
  retired and could not erase. With
  `LOOM_CODE_INTEL_ENABLED=false` the page cannot list repositories, but
  `code.repo.remove` (over HTTP, MCP or the SDK) and `code.repo.remove_all` (over HTTP
  or the SDK) are still served; the other replicas then sweep their copy of the mirror
  only once code intelligence is on again.
- **Erase an index.** `erasure.request` with `scope_type = namespace` on a code namespace
  also purges indexed content and the `git_head` watermark. An active self-service
  entry can bootstrap again; an operator-configured entry needs a full
  `loom code backfill --org <org> --namespace <namespace>` before incremental ingestion
  resumes. A targeted `--paths-file` repair does not restore that watermark. Add
  `--embed` to request vector rebuilding in the same backfill. To keep the namespace
  unindexed, first retire the self-service entry or remove the operator entry from
  `LOOM_CODE_REPOS_JSON`.
- **Writes during an erasure.** While an erasure that may reach a code namespace is
  unfinished, the ingest pass, the compiler tiers, the summary, embed recovery, coverage
  import and graph stats workers skip it and `code.refresh` answers `ERASURE_RUNNING`. The
  purge refuses with `OVERLOADED` while work begun before the erasure was recorded may
  still write the namespace: a live entry lock or `code.refresh` lease on it, or a code
  worker's pass that may have begun before then (an enabled worker with no finished pass
  yet counts), until that pass's deadline; a worker status that cannot be read refuses
  too. On Loom Lite only the code workers its one process runs count, since no other
  process opens its data directory. The recovery worker retries the erasure; once it has
  given up, repeat the request. This is best effort: a statement already sent, or a
  writer of an older build, can still leave rows, and `verify.residue` then fails the
  saga so it is repeated.

## When a tier fails

Each tier that keeps an entry current (the mirror fetch, the parser ingest and every
compiler tier) records its last outcome on the entry: when it fails, the error with
credentials redacted, an error kind, the one fix for that kind, `failing_since` and the
failed passes in a row. The next pass that succeeds clears it. A tier run from cron
records the same way when it runs under `loom code entry-lock --tier <tier>`;
`loom code scip-delta` and `scip-full` record by themselves.

A Go module whose dependencies this host cannot fetch (Go reports a private repository,
often the repository's own modules through a vanity import path) is not a failure: the
Go tier indexes the rest and records the tier `unavailable`, kind
`dependency_unavailable`, with the fix (set `LOOM_CODE_SCIP_GO_PRIVATE` and give the
tier's user a git credential for that host; Go says the same of a path or version that
is wrong or gone). The note is written once, counts no passes, is never a
`code_tier_failing` problem and is not in `as_of.failing_tiers`, so an agent's code
answer does not flag those modules. It reflects the last run that built modules: a pass
that builds nothing leaves it, and the next run that builds without such a failure
clears it, so it comes back when a module that still cannot fetch its dependency next
changes. Under `entry-lock --tier go`, which sees only its command's exit and output, a
clean exit with no such failure clears it. A module that fails for any other reason
still fails the tier, and its record names the unreachable ones too. Every pass runs a
module that fails the tier again, from the base of the window it failed in, until it
builds, whether or not the branch has moved. The unreachable modules of that pass run
again with it, so the pass that builds it records them `unavailable` instead of clearing
the tier. A failing `module` record that no retry key names clears `scip_commit_go`
(detail `module failure`), so the next passes run every module until one finishes. A
delta refused from a retried module's base holds that module's run only: the window's
modules still run and the watermark moves on. Each refused run is held at its target; a
pass with several holds runs the rest. A held module is still owed, and the
unreachable modules of its pass stay owed with it, running again on every pass until it
builds. Every pass writes the record its own modules give, whatever record it finds: a
module that failed to build in that pass makes it `module`, since its cause is only in
that pass's output; else a held run makes it `file_refused`, whose fix names the cap to
raise; else an unreachable module makes it `unavailable`; else it is ok. The record
names the held and unreachable modules beside its kind's own, so a pass that builds the
failed module beside a hold turns its record back to `file_refused`. A pass of one run
that is held whole builds nothing and writes the hold's record the same way. A `module`
record written beside a hold keeps the refusal's own line, so the next record's fix still
names the cap.

The record is read where each reader already looks:

- an agent's code answers carry it in `as_of.failing_tiers`
  ([freshness](../features/code-index/freshness.md#the-as_of-block));
- `code.index_status` and `code.repos` return it in `tier_health`, and the dashboard's
  repository card shows the failing tier, since when, how far behind and the fix, and
  any `unavailable` tier with its fix;
- once a tier has failed `LOOM_CODE_TIER_FAILING_WARN_PASSES` passes in a row or for
  `LOOM_CODE_TIER_FAILING_WARN_HOURS`, it is the `code_tier_failing` problem in
  `/v1/health`, the dashboard banner and `loom doctor`
  ([monitoring](./monitoring.md#v1health)): a line per failing entry and tier, up to
  five, with its reason, and each distinct fix once. `loom doctor`, which reads with the
  deployment's own credentials, also names each entry it lists, up to five, as
  repository@branch (org/namespace) with the error line that says why; `code.repos`
  names the rest. A platform admin's token reads the same for every entry that is not
  [restricted](../architecture/security.md#restricted-namespaces); a restricted one reads
  as "a restricted entry", as does one whose classification cannot be read. Any other
  caller reads no entry, since `/v1/health` answers without a token;
- for push alerting, the `loom.code.tiers_failing` gauge counts the entries the
  `code_tier_failing` problem reports, by tier, kind, owner and severity, beside
  `loom.code.tier_entries` ([telemetry](../features/observability/telemetry.md)), with an
  alert in `deploy/dashboards/code_plane.json` and, for Prometheus, the chart's rules
  ([alert rules](./kubernetes.md#alert-rules)). They fire on many entries across orgs
  failing for a cause the operator owns or may own, never on one entry, and never on a
  kind the tenant owns. The gauges count only the tiers whose worker is enabled, since
  no other runner keeps a tier's entry count: a tier run from cron with its worker off,
  or fetch and ingest under `code.refresh` alone, is in the problem, not in the gauges.

On Loom Lite a compiler tier whose record's worker is switched off is left out of all of
these: no other process opens its data directory, so the tier runs nowhere and its last
record is not a live failure. Turning the tier back on shows the record until its next
pass.

Any other record stays until a run of its tier rewrites or drops it, so a tier that
nothing runs any more keeps its last failure: it stays a `code_tier_failing` problem,
and the ingest pass keeps counting its frozen watermark's lag, so it can turn `error`.
Once the worker's switch-off has rolled out to every instance, stop the tier's cron jobs
(`loom code scip-delta`, `loom code scip-full`, `loom code entry-lock --tier`) and run
`loom code forget-tier --tier <tier>`. It drops the tier's failing records on every
configured entry (`--org` and `--namespace` narrow it) through the record's own writer,
each under the entry's lock, and leaves ok records alone. It skips an org this cell does
not admit (suspended, offboarding, deleted or with no registry row), a namespace being
erased and an entry whose lock another pass holds, and counts an entry whose lock cannot
be taken (no writable `LOOM_CODE_SCIP_LOCK_DIR` on this host, say) as failed; either
exits 1, and a rerun drops what is left. It exits 2, with nothing declared or written,
when `--org` and `--namespace` name no configured entry. A `code.refresh` call runs the
fetch and ingest tiers of its entry again, so a record it writes after the drop is a
live result.

The command exits 4 while the tier's worker finished a supervisor pass, on any instance,
within two of its intervals plus pass deadlines: about 34 minutes for fetch and ingest
and about 28.5 hours for `clang_full` at the default settings. Only finished supervisor
passes count, and a later manual pass on the same instance (`loom code backfill`, `loom
code scip-delta`) does not hide one. A worker held at admission (by a model change, say)
or still in its first pass on an instance writes no pass row and does not hold the
command back, which is why the switch-off must reach every instance first. On Loom Lite,
run it with the server stopped; it refuses at once while the configuration still enables
the tier's worker, since the server's next start would record the tier again. Running
servers stop reporting the dropped records at their next code repository refresh.

Each dropped record costs a handful of statements in a row: the entry's lease taken and
released, one erasure-ledger read, the record read, its next version and a one-row
insert. That is the cost of one failing pass of the tier on that entry, which wrote the
record the same way; on a cell where thousands of entries failed, the command runs for
minutes and adds one part per record to `loom.code_index_state`, merged as a pass's
writes are.

The kinds (`_KINDS`) and their fixes (`fix_for`) are in
[`server/code/domain/index/tier_health.py`](../../server/code/domain/index/tier_health.py).
A failure that matches no kind reads "unclassified error" and carries the end of
the output to read.

## Failure model

| Failure                                                                                                                 | Behaviour                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              | Recovery                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| ----------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `git fetch` fails                                                                                                       | watermark unmoved; the entry's `fetch` tier records the error, its kind and fix (`tier_health`)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        | the next pass (supervisor backoff)                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| crash mid-commit                                                                                                        | the commit is re-run                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   | idempotent upserts                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| a file fails to parse                                                                                                   | chunks without symbols, `code_files.index_error` set (a parse past `code_parse_timeout_s` or `code_parse_memory_mb` included, and one that could not run in its process)                                                                                                                                                                                                                                                                                                                                                                                                               | `code.index_errors` lists them; fixed by the next change or a repair (raising either limit re-reads none)                                                                                                                                                                                                                                                                                                                                                                                      |
| every file fails to parse with `LookupError` "... is loaded from outside the interpreter's site-packages"               | chunks without symbols for every file: tree-sitter or a grammar is installed where the parse process does not see it                                                                                                                                                                                                                                                                                                                                                                                                                                                                   | install the tree-sitter packages into the server interpreter's own environment, not through `PYTHONPATH` or the user site                                                                                                                                                                                                                                                                                                                                                                      |
| embedding provider down                                                                                                 | chunks stored without vectors; lexical search still serves                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             | `code_embed_recovery`                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| embedding provider refuses the key (a 403, a 401 outside the workload-token bearer mode, or Gemini's 400 for a bad key) | `loom code backfill --embed` exits 2 before indexing; ingest stores a refused batch as stubs with one call; on a 401 or that 400, `code_embed_recovery` leaves the org's stubs with no attempt spent and records a failed leg each time it asks, at most once per full-scan interval, and `--phase embed` stops and exits 1; a 403 is charged to each text, stored as its status and code                                                                                                                                                                                              | fix the key: recovery embeds them once the wait (`LOOM_CODE_EMBED_RECOVERY_FULL_SCAN_SECONDS`) is over; rows marked failed by an earlier outage, or by 403s, need `loom code backfill --phase embed --include-poisoned`                                                                                                                                                                                                                                                                        |
| compiler-tier apply fails                                                                                               | batch `failed` with the error                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          | `loom code scip-retry <batch_id>`                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| a compiler-tier pass fails or hangs                                                                                     | the harness's timeout ends a hang, and the pass deadline (that timeout plus headroom for the git steps and the apply) cancels anything else; the entry lock is freed; a failure the pass reports (the harness's own timeout included) is recorded with its kind and fix in `tier_health`                                                                                                                                                                                                                                                                                               | the next pass; `workers.status` names the timeout                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| compiler-tier window base unknown (history rewritten, pruned mirror)                                                    | every `scripts/scip_harness/` tier exits 3, never an empty delta; the Python, TypeScript and Go workers clear the tier's watermark                                                                                                                                                                                                                                                                                                                                                                                                                                                     | the next run is a full index for that tier (`code_scip_full` for C/C++)                                                                                                                                                                                                                                                                                                                                                                                                                        |
| a compiler-tier document fails to parse or convert (a string that is not UTF-8, say)                                    | the converter skips it with a warning, which the worker logs, and converts the rest; the file keeps its compiler rows; a delta marks it stale if that file is in its window, and after one that fails to parse, so is a window file with a factory call, whose constructor may be in it, or with a symbol the rest of the index leaves with several bases, one of which it may show to reach another (`code.callers` and `code.callees` name it in `scip_stale_files`), and a full run does not retire them; with `LOOM_CODE_SCIP_STOP_ON_FAILED_DOCUMENT=true` the pass fails instead | the next delta that carries the file without skipping it empties the mark, and N-1 neither reads nor empties one (rule 150); a mark of a file the entry no longer keeps is emptied by the tier's next apply, and one of a tier the entry no longer runs by `DELETE FROM loom.code_index_state WHERE org = '<org>' AND namespace = '<namespace>' AND startsWith(state_key, 'scip_stale:<tier>:')`                                                                                               |
| a compiler-tier document's path is not UTF-8                                                                            | the converter drops it with the warning a window gives such a name (`scip_to_delta: warning: skipping a path that is not UTF-8`), which the worker does not log, and converts the rest; nothing is listed or marked stale, with `LOOM_CODE_SCIP_STOP_ON_FAILED_DOCUMENT=true` too                                                                                                                                                                                                                                                                                                      | none: no tier holds a row under such a name                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| a compiler-tier delta is a link, not a regular file, or oversize, or the Go harness writes more deltas than modules     | the delta is refused (`FileRefused`, or `Go harness wrote more deltas than its N module(s)`) and the entry's pass fails; the watermark stays; a `FileRefused` delta holds the tier (no harness runs) until an input of its run changes (above), extra deltas rerun every pass                                                                                                                                                                                                                                                                                                          | oversize: raise `LOOM_CODE_SCIP_DELTA_FILE_MAX_MB` and `LOOM_CODE_SCIP_DELTA_MAX_NODES` (they bound work and the path text kept); for a file entry over the round budget raise `LOOM_CODE_SCIP_DELTA_ROUND_MAX_NODES`, within the worker's memory; a file entry over the fixed character cap is named, and no setting changes that cap: the file it indexes is what to split; a link, a non-regular file or extra deltas keep the failure until the repository changes or the entry is removed |
| GitHub rate limit                                                                                                       | the pass ends, cursor unmoved                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          | the next pass                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| branch force-pushed (watermark no longer an ancestor)                                                                   | watermark reset to the new head, logged                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                | `loom code backfill` to re-derive                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| weekly graph stats fail                                                                                                 | last week's ranks keep serving                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         | the next weekly pass                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |

The code index's fleet gauges (`loom.code.tiers_behind`, `loom.code.tiers_failing`,
`loom.code.entries_with_stale_files` and their denominators) are catalogued in
[telemetry](../features/observability/telemetry.md); one entry's lag and errored files
are in `code.status` and `code.coverage`; what to alert on is in
[monitoring](./monitoring.md#what-to-alert-on), and the "Loom — Code Plane" dashboard is
defined in `deploy/dashboards/code_plane.json`.

## Related

- [Repositories](../features/code-index/repositories.md): self-service repositories,
  maintainers and readers
- [Freshness](../features/code-index/freshness.md): how a client reads index lag
- [Code index architecture](../architecture/code-index-architecture.md)
