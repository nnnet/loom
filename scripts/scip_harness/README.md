# SCIP harness — compiler-tier deltas for the loom code plane

Produces the `tier='scip'` (compiler-exact) symbols and call edges by
running [scip-clang](https://github.com/sourcegraph/scip-clang) over the
**changed translation units** of one commit range, converting the protobuf
index to loom's versioned JSON delta, and uploading it chunked through
`POST /v1/code.scip_ingest`. The `code_scip_apply` worker assembles and
applies complete batches idempotently.

Run it per merge or nightly. The C/C++ harness configures CMake (compile
database only) when `build/compile_commands.json` or `build/CMakeCache.txt` is
missing, or the cache was made in another directory or names a compiler other
than the one it picks (`CC` and `CXX`, or else the first of `clang-22`,
`clang-21`, `clang-18` and `clang` on `PATH`), and reconfigures on the existing
`build/` cache before a full index and for a window that adds a translation
unit or edits a `CMakeLists.txt` or `.cmake` file; a configure that fails fails
the run. A CI job that builds with clang can reuse its build tree only when it
configured this checkout's own `build/` directory with the compiler the harness
picks.

## Contract

Every tier runs the same five steps; only the first is language-specific.

| Step    | What                                                                                                         | Where                                                                                                                         |
| ------- | ------------------------------------------------------------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------- |
| window  | `<base>..<head>` of the source checkout: changed files, and deleted ones (a rename's old path included)      | `lib.sh` `window_files`                                                                                                       |
| index   | the tier's indexer writes one SCIP file; a window of only deletions skips it (an empty index)                | `run_delta.sh` (scip-clang), `run_python_delta.sh`, `run_typescript_delta.sh`, `run_go_monorepo_delta.sh`, `run_jvm_delta.sh` |
| convert | SCIP file to loom's JSON delta, documents sorted by path                                                     | `scip_to_delta.py`                                                                                                            |
| deliver | `DELTA_OUT=<file>` (`DELTA_OUT_DIR` for Go) writes the delta; otherwise it is uploaded to `code.scip_ingest` | `lib.sh` `convert_delta`                                                                                                      |
| apply   | the worker (or `code_scip_apply` for an upload) applies the delta and advances the tier's watermark          | `server/code/workers/scip_*.py`, `server/code/app/index/scip_delta.py`                                                        |

The in-server workers call the scripts by path with
`<checkout> <base|--full> <head>` and `DELTA_OUT` (`DELTA_OUT_DIR` for Go) set. Exit
0 with no delta file means the window has nothing for the tier. Exit 3
(`EXIT_BASE_NOT_FOUND` in `lib.sh`) means base not found: the caller should
rerun as a full index; no delta is written. Any other exit is a failed run. The converter prints one `delta: N files, …` summary
line, then `wrote <file> (sha …)`.

A document the converter cannot parse or convert (a string that is not UTF-8,
say) is skipped: it is named once on stderr (`scip_to_delta: warning: skipped
document …`) and counted in the summary line. It is listed in the delta's
`skipped_files` when it is one of the files the delta converts (a window's
own, or any in a full run). The rest of the index converts. The constructor
scan reads every document, so after it skips one, a converted file with a factory
call (`std::make_shared<T>`) is skipped too: the skipped document may declare
`T`'s only constructor, and without it the call would have no edge. The ancestor
scan reads every document too, and the converter keeps only the bases of a symbol that
no other of its bases reaches. After that scan skips a document, a converted file with
an edge from a symbol left with several such bases is skipped: the skipped document may
show that one of them reaches another. A document whose path is not UTF-8 is
dropped instead, with the warning a window list gives such a name
(`scip_to_delta: warning: skipping a path that is not UTF-8: …`): no tier holds a
row under that name, so it is neither listed nor marked stale. A
document whose records end before its own name can be read fails any run, and in
a run over every document (no `--changed-files`) so does a failed document with
no path field, since the server would read its file as gone. The server
keeps that file's compiler rows and marks them stale until a later delta converts
it. A delta that lists skipped files is `delta_version` 2, which a server that
applies version 1 only refuses. With
`SCIP_STOP_ON_FAILED_DOCUMENT=1` (the server sets it from
`LOOM_CODE_SCIP_STOP_ON_FAILED_DOCUMENT`) `convert_delta` passes
`--stop-on-failed-document`, and such a document fails the run. An index whose
records cannot be read to the end fails the run either way.

`run_typescript_delta.sh` treats a member whose scip-typescript exits with an
error the same way: the other members' parts are merged, and the files the
failed member owns go to the converter as `--failed-files`, NUL-separated so a
name holding a tab or a newline arrives as the one path it is. Those in the
delta are warned about, counted and listed in `skipped_files`; a converted
file that refers to a constant defined in one of them is skipped too. The
pass fails instead with `SCIP_STOP_ON_FAILED_DOCUMENT=1`, when a member is
killed by a signal (exit above 128: a heap abort, a SIGKILL), or when every
member failed.

## Requirements

- a ClickHouse checkout that `cmake -G Ninja` can configure (the harness
  only configures — no build)
- `scip-clang` release binary on PATH (or `SCIP_CLANG=/path`); budget
  ~2–4 GB RAM per parallel job
- `git`, `python3` with `pip install 'protobuf>=7.35.1' httpx`
  (harness-only deps — deliberately NOT loom server deps)
- a loom WRITER token for the code namespace in `LOOM_API_KEY`

## Per-merge delta

```bash
LOOM_API_KEY=... scripts/scip_harness/run_delta.sh \
    ~/ClickHouse <base_sha> <head_sha> https://loom.example
```

Changed-TU selection: changed `.cpp` files, plus every TU that includes a
changed header (`git grep` for its file name, capped at `MAX_TUS=200` — above the cap it
degrades to the changed `.cpp` only and the skipped header fan-out heals on
the next `--full` run). The delta carries the window's files and every TU
selected, so an includer of a changed header gets its edges refreshed.

## Full backfill (the scip base index)

```bash
LOOM_API_KEY=... scripts/scip_harness/run_delta.sh ~/ClickHouse --full "" https://loom.example
```

Hours on a 16-core/64 GB box; uploads in ≤8 MB parts; `code_scip_apply`
drains them at its own pace. Progress: `loom code stats` or
`POST /v1/code.scip_status {"batch_id": ...}`.

## Constructor calls through factories

`std::make_shared<T>(...)` / `std::make_unique<T>(...)` call `T`'s
constructor inside the library template, so scip-clang records only a type
reference at the template argument. The converter reads the source line
under that reference (`--source-root`, default: the index's `project_root`,
i.e. the checkout the harness ran in) and emits a `calls` edge to each known
constructor overload of `T`. A `--full` run that skipped no document claims the `ctor_calls`
feature in the delta; the server records it in `code_index_state` and `code.callers`
stops labelling a constructor's empty answer `ctor_edges_absent` for that
namespace. Every full C++ conversion (`--full`, or no `--changed-files`) also carries
the `full` feature, so a full run that makes no claim, uploaded or applied by a worker,
withdraws the recorded one, and the label stays until a full run with source skips no
document: the document its constructor scan skipped may lie outside the files it
converts, where no stale mark names it. The next answer reads the withdrawal; a new
claim reaches answers within the hour each server process caches its absence.
While a C++ (`clang` tier) file is marked stale (a run skipped its document),
`code.callers` gives the label back, since that file may hold the only factory call;
once a delta converts the file, the label lifts if the last full run made the claim.
Per-merge deltas emit the edges for their files but make no namespace-wide claim — run
`--full` once to make it.

## Go

`run_go_monorepo_delta.sh` runs [scip-go](https://github.com/scip-code/scip-go)
once per `go.mod` directory (or the `MODULES_FILE` list a merge touched, NUL-separated
so a module directory ending in a newline survives) and converts each through the same
`scip_to_delta.py`. scip-go's symbols
(`scip-go gomod <module> <version> <pkg>/<Name>#|().`) parse through the
generic descriptor grammar, no scheme branch: `<module>/<pkg>::<Name>`
functions, `class` structs, `calls` / `inherits` / `overrides` edges. The
parser tier (lang_go) folds with them by path, bare name and line.

A single-module repository is the case of one `go.mod` at the root: that
module's directory is `.`, its path prefix is empty, and in `DELTA_OUT_DIR`
mode its delta is written to `.json`. A module below the root is converted
with `--path-prefix <dir>`, so the delta's paths are repository-relative like
the parser tier's and the two tiers fold.

```bash
go install github.com/scip-code/scip-go/cmd/scip-go@v0.2.7   # the image's version; the module moved from sourcegraph/
DELTA_OUT_DIR=/tmp/deltas JOBS=4 scripts/scip_harness/run_go_monorepo_delta.sh <checkout> --full $(git -C <checkout> rev-parse HEAD)
LOOM_API_KEY=<writer> JOBS=4 scripts/scip_harness/run_go_monorepo_delta.sh <checkout> http://127.0.0.1:7777 <org> <namespace>
```

With a base commit instead of `--full` each module's delta carries only the
Go files the window changed or deleted, and a module the window did not touch
is skipped: the shape the in-server `code_scip_go_delta` worker runs per merge
(settings `code_scip_go_*`). `JOBS` runs modules in parallel; a module whose
`go mod download` fails is skipped and logged; generated documents are dropped
by default (`EXCLUDE_GENERATED=0` keeps them).

Measured on sqlc (116 packages, 3,447 Go files): 2 min, a 12 MB index,
7,457 symbols and 11,538 edges. On a 238-module monorepo, a
425-file module: 5,461 symbols, 37,909 edges, 5 min. The apply worker
applies batches for REGISTERED namespaces only; a bench namespace registered
by `LOOM_CODE_REPOS_JSON` for the CLI runs the pass once from the worktree.

## Conversion only (no upload)

```bash
python3 scripts/scip_harness/scip_to_delta.py \
    --index index.scip --commit $sha --dry-run delta.json
```

## Failure model

- missing parts → batch stays `pending` (parts TTL 7 days); re-upload the
  same batch_id idempotently
- apply failure → batch `failed` with the error; `loom code scip-retry <batch_id>`
  after fixing the cause
- the fast (tree-sitter) tier keeps serving throughout — scip rows only
  ever _upgrade_ answers
- text that is not UTF-8 in a document (documentation, a display name;
  scip-typescript can write it, and python-protobuf refuses it) is read with
  each such byte as `?`, and the converter names the document once on
  stderr; a symbol that is not UTF-8 skips its document, and a path that is
  not UTF-8 drops it (above)

## Getting scip-clang

On linux-x86_64, use the v0.4.0 release binary and check it against its
published digest:

```bash
curl -fsSL -o var/bin/scip-clang \
  https://github.com/sourcegraph/scip-clang/releases/download/v0.4.0/scip-clang-x86_64-linux
echo "06fd18c576f979a726c651594644ec4a35db4f471f2160b3f72eb89fa6001784  var/bin/scip-clang" | sha256sum -c -
chmod +x var/bin/scip-clang
```

## Building scip-clang on linux-arm64

Upstream publishes no linux-arm64 binary (sourcegraph/scip-clang#542); on
aarch64 hosts build from source — verified on
scip-clang 0.4.0, ~6 min on 32 cores:

```bash
sudo apt-get install -y g++ zlib1g-dev libzstd-dev   # bazel bootstraps the rest
git clone --branch v0.4.0 https://github.com/sourcegraph/scip-clang && cd scip-clang
git rev-parse HEAD   # 1860adf8deab7870fed2199eadc190e3965a92ff
bazel build //indexer:scip-clang --config=release
cp bazel-bin/indexer/scip-clang <loom checkout>/var/bin/scip-clang
```

ClickHouse checkout prerequisites for a full index: clang 22
(apt.llvm.org), then a configure-only cmake for compile_commands.json:
`cmake -DCOMPILER_CACHE=disabled -DENABLE_RUST=0 ...` (no build needed).

## TypeScript

`run_typescript_delta.sh <checkout> <loom_url> [org] [namespace]` runs
[scip-typescript](https://github.com/sourcegraph/scip-typescript) over a
workspace (`--pnpm-workspaces` / `--yarn-workspaces` inferred), converts
the index with the same `scip_to_delta.py` (the `scip-typescript` scheme
is detected from the first symbol) and uploads under producer
`scip-typescript`; the watermark is `scip_commit_ts`.

What the converter makes of a scip-typescript symbol
(`scip-typescript npm @langfuse/shared 1.0.0 src/server/repositories/`scores.ts`/getScoreById.`):

- the package name maps to its workspace directory through the checkout's
  `package.json` files (`--source-root`), so the qualified name is the
  tree-sitter tier's module-scoped name
  (`packages.shared.src.server.repositories.scores::getScoreById`) and
  reads merge the tiers by qualified name;
- `Name#` is a class / interface / type alias / enum (the keyword on the
  definition's line decides), `f().` a function or method, `x.` a
  const — or a function when its definition has a body span (a const-bound
  arrow); `Class#`<constructor>`().` is `Class::constructor`; parameters,
  type parameters, object-type members (`x0:`), externals and locals are
  skipped;
- a reference to a function is a `calls` edge from the innermost enclosing
  definition (spans only — never the nearest-preceding fallback scip-clang
  needs); a reference to a type is a `uses_type` edge; `is_implementation`
  relationships are `inherits` (types, interfaces included) / `overrides`
  (methods);
- a reference to a `x.` term whose definition the index does not hold (a delta
  that indexed one member, the term in another) is read as a function only
  by the store: the converter lists the edge in the file's `held_edges`, apart
  from `edges`, and the apply moves it into `edges` when the target's stored
  compiler-tier row is a function and drops it otherwise
  (`edges_dropped_unresolved`), so a one-member delta writes the `calls` edges a
  full pass writes into the arrow consts of the members it did not index. A
  server that does not know `held_edges` ignores the list and writes none of
  them.

Requirements: node 22 or 24, `npm i -g @sourcegraph/scip-typescript@0.4.0`, the
checkout `install`ed (`pnpm install --frozen-lockfile --ignore-scripts` is
enough), and `pnpm` on PATH for a pnpm workspace, `yarn` for any other
`workspaces` root (`yarn-modern`, from `scripts/install-code-toolchains.sh`,
instead when its `yarn.lock` is a modern lockfile). The first `yarn-modern` on
PATH must be found through an absolute PATH entry: the harness runs inside the
checkout, where a relative entry would find a file the repository committed.
**An unbuilt monorepo loses every cross-package reference**: a package's
`exports` table points at its `dist/`, which does not exist, so
`import { f } from "@langfuse/shared"` resolves to nothing. Run
`scip_ts_paths.py <checkout>` first — it derives `compilerOptions.paths` from
the workspace packages' `exports` (dist → src) into each consumer's
`tsconfig.json` (backups beside them; `--restore` puts them back) — or build the
packages. Measured on langfuse: 4,603 files, ~4 min, a 384 MB index.

## JVM (Java and Scala)

`run_jvm_delta.sh` builds ONE index over the whole checkout and uploads
ONE delta under producer `scip-jvm`; the watermark is `scip_commit_jvm`, and
it advances only when the whole window's batch applied — a partial
application cannot strand an un-indexed module. scip-java drives a single
module's Maven build (from a multi-module root it builds the reactor but
writes no index), so the pass runs it once per `pom.xml` directory and
writes each module's output to a part of the pass index of its own through
`semanticdb_to_scip.py --merge-from --prefix <dir>`, the module's directory
prefixed onto every document path; one `--merge-from` run over every part
builds the pass index at the end. A root `mvn install -DskipTests` first
puts sibling artifacts in the local repository where a module's own build
resolves them. mvn, scip-java and the git checkout never see
`LOOM_API_KEY` — the writer credential stays with the uploader.

In upload and `DELTA_OUT` modes every build runs in a worktree of the indexed
commit under the pass's temp directory (`git worktree add --detach`), removed
when the pass ends. Each
source compiles from scratch there, so every payload a scan finds is this
pass's output; a reused checkout's `target/` would keep payloads an earlier
build wrote, which a build that emits none for a file (the plugin removed, an
incremental compile that skipped it) would leave to be published. The
checkout's working tree is neither written nor cleaned: its tracked files, local
edits and build output stay as they are. Its repository is written: an upload
fetches the indexed commit into it, and the worktree is registered there (under
`.git/worktrees/`, left behind if the pass is killed), so a checkout this user
cannot write fails. Those git commands run with hooks off
(`core.hooksPath=/dev/null`): a relative `core.hooksPath`, as husky sets it,
names a tracked file, and a hook would run outside the sandbox with the
harness's whole environment. A window that needs no build (no JVM change, or deletions
only) is read from the two commits and adds no worktree. A `DELTA_OUT` run needs `<head>` in the checkout. The worktree
holds no submodule content, whatever the checkout has initialized: a build that
reads a submodule fails, and nothing uploads.

The Scala route rides the same build: wherever a pom declares the
[semanticdb-scalac](https://scalameta.org/docs/semanticdb/guide.html)
compiler plugin, the build emits `.semanticdb` files under
`target/*/META-INF/semanticdb`, and `semanticdb_to_scip.py` folds those
documents into the pass index (scip-java emits the `.java`
documents, the converter the `.scala` ones; a path never comes from both).
A pom without the plugin is simply Java-only. Declaring it takes a
`provided`-scope dependency on `org.scalameta:semanticdb-scalac_<scala>`,
a copy of the plugin jar into `target` (the maven-dependency-plugin), and
scalac args
`-Yrangepos -P:semanticdb:sourceroot:${project.basedir} -Xplugin-require:semanticdb -Xplugin:<the jar>` — the sourceroot is the MODULE's own root, so the emitted document paths are module-relative like scip-java's and the merge's `--prefix` applies the module directory exactly once;
`tests/fixtures/scip_jvm/` in this repository wires all of it (its poms are
named `pom.xml.template` so a test fixture is not mistaken for a build
manifest by repository-wide scans; copy the tree and name them `pom.xml`
before a real-tool run).

What the converter makes of a maven symbol — scip-java's
`semanticdb maven maven/<group>/<artifact> <version> example/App#main().`
and the Scala converter's `scip maven <group>:<artifact> <version>`
spelling, one branch for both:

- the qualified name is the fast tier's Java lane spelling: the document's
  path dotted with the extension dropped, then the type/member chain
  (`java-mod/src/main/java/example/App.java`'s `main` is
  `java-mod.src.main.java.example.App::App.main`), so the tiers fold by
  qualified name;
- a kind comes from the index's own `SymbolInformation` table (an interface
  stays `interface`; a Scala object is a `class`, the honest neighbour),
  else the descriptor's shape; `f().` is a function, `Name#` a class, `x.` a
  field; parameters, type parameters, package chains, locals and JDK
  targets are skipped;
- the signature is the descriptor chain on the row and the edge endpoints
  alike — never the module's coordinate or version, so a pom bump keeps every
  symbol id and its edges; a definition resolves through an exact
  symbol-string map (its own module's scope — two modules defining one chain,
  a split package or a duplicated name, keep their own rows), and a reference
  whose spelling differs from its target's (a Scala reference to a Java
  definition) falls back to the chain map's first definer — the split-package
  ambiguity;
- a reference to a function is a `calls` edge from the nearest preceding
  callable by line and column (neither JVM producer emits enclosing ranges)
  only inside that callable's body as the source bounds it: the body ends at
  a `;` or `}` after the definition on its line, and at the first later
  non-blank line indented no deeper than the definition's line (a closing
  `}`, the next statement of a class or object body, a `static {` block).
  A definition after a `{`, `}` or `;` on its line, as in
  `object Main { def helper() = 1`, has the rest of that line as its body:
  the line's indentation is the enclosing block's. The fallback emits no
  edge in any of these cases:
  - another definition lies between the callable and the reference (a
    field initializer);
  - the callable shares its position with another definition (an implicit
    constructor at its class's name);
  - the converter has no source for the document;
  - the document carries enclosing ranges and the reference lies outside
    every span;
  - the document holds a line end other than LF and CRLF that Python's
    `splitlines` or a producer honours, so its line numbers can differ from
    the producer's: a lone CR, which scalameta before 4.9 does not count; FF
    and SU, which Scala 3 counts; VT, U+001C to U+001E, U+0085, U+2028,
    U+2029;
  - the document holds any other C0 control but tab (NUL from a UTF-16 or
    UTF-32 source, ESC from an ISO-2022-JP one: encodings that do not read
    an ASCII line one character a byte);
  - the callable's definition line holds a character other than ASCII. The
    producer counts that line's columns in UTF-16 units of the text its
    compiler decoded in the declared encoding (`project.build.sourceEncoding`
    or a plugin's `-encoding`), which need not be the UTF-8 the converter
    reads; only an ASCII line reads the same in every ASCII-compatible
    encoding.

  Every doubt loses the edge rather than guessing one; targets the pass
  index defines nowhere (the JDK, a dependency) emit no edge. Two common
  layouts lose every such edge: Allman braces put a method's `{` on its own
  line at the method's indent, and scalafmt's default dangling `)` puts a
  multi-line signature's `): T = {` at the def's indent, so in both the next
  line ends the body before any statement.

```bash
# scip-java: the release jar on PATH as a launcher, or SCIP_JAVA=<command>
DELTA_OUT=/tmp/delta.json SCIP_JAVA=scip-java MAVEN=mvn \
  scripts/scip_harness/run_jvm_delta.sh <checkout> --full $(git -C <checkout> rev-parse HEAD)
LOOM_API_KEY=<writer> scripts/scip_harness/run_jvm_delta.sh <checkout> http://127.0.0.1:7777 <org> <namespace>
```

An upload applies only when the `code_scip_apply` worker runs — enable it
(`code_scip_apply_enabled`, off by default), or the harness uploads its
batches, waits out the status poll and exits nonzero with nothing applied.

No worker of this deployment runs the JVM harness. In upload and
`DELTA_OUT` modes every build goes through `jvm_build.py` as a repository job, which the harness runs from the
Loom root so the deployment's settings (its `.env`, `LOOM_SETTINGS_FILE`) apply
wherever the harness was started, and an operator's
`LOOM_CODE_SANDBOX_REQUIRED` is honoured. The build sees only an allowlist of the
harness's environment (`PATH`, `HOME`, `JAVA_HOME`, `MAVEN_OPTS`, `LANG`,
`TMPDIR` and the proxy variables). Inside the sandbox it may write only the
worktree, its own temporary directory and the Maven cache, never the pass's
lists or index, and its one route out is the job's relay, which the command
reaches behind `jvm_env.sh`. Maven reads no proxy variable, so `jvm_env.sh`
writes the relay into a `settings.xml` of the job's own `HOME` and points
`user.home` there; the JVM's own downloads (the Maven wrapper's downloader) read
the `http(s).proxyHost` and `http(s).proxyPort` properties it adds to
`MAVEN_OPTS`. It wires only the sandbox relay's form, `http://127.0.0.1:<port>`:
any other `HTTPS_PROXY` (an operator's proxy, with or without credentials or a
port) is not wired into Maven, and it prints one line saying so. It writes into
`HOME` only when `JVM_OWN_HOME=1`, which `jvm_build.py` sets for a sandboxed job
alone, so a build run without the sandbox never writes into the operator's home.
Maven there reaches public repositories through
the relay alone (Maven Central, unless a pom names another) and never reads the
operator's `~/.m2/settings.xml`, so a build that resolves through a private
mirror or a repository that needs credentials fails, and nothing uploads. A
host without the sandbox, where `LOOM_CODE_SANDBOX_REQUIRED` is not set, runs
the build as a plain child process of the harness's user, which sees only that
allowlist. `JVM_BUILD_TIMEOUT` is the seconds each Maven or scip-java
job may run (default 7200). Every build installs into `JVM_M2` when it is set
(default: a directory under the pass's temporary directory).

Job mode (`JVM_JOB=1`, which needs `DELTA_OUT`; without it the harness exits 2)
is for a caller that runs the whole harness as one repository job: every build
runs directly inside that job behind `jvm_env.sh`, with no build-job helper, no
nested sandbox and no worktree. The
tree is the tier's own checkout, which the caller moves to `<head>` with a forced
checkout and `git clean -ffdxq` before the job; the harness exits 2 when the
checkout is at another commit, and only reads git there, since the job cannot
write its `.git`. Every JVM gets `-Xmx<JVM_HEAP_MB>m` (default 4096) and a
`java.io.tmpdir` inside the pass's work directory: JVMs read neither `TMPDIR`
nor the job's memory limit. Maven gets
both through `MAVEN_OPTS`, with `-Dmaven.compiler.maxmem` for the javac it
forks, and scip-java through `SCIP_JAVA_OPTS`; an inherited `MAVEN_OPTS` is
replaced. The builds see the job's environment, so `JVM_OWN_HOME=1` belongs
only in a job whose `HOME` is the pass's own.

`scip_to_delta.py` writes `delta_version` 3 for
any JVM producer (`scip-jvm`, `scip-java`, `jvm`), whoever runs it: a server
that applies versions 1 and 2 only refuses the batch instead of applying it as
the C++ tier's. A JVM upload names `--indexed-at`, the Unix second on the
server's clock when the fast tier reached `--commit` (its `git_head` state
row's time), which the converter refuses to upload without and the server
fails a batch without before any row: dated at the apply instead, the
watermark would read a file the fast tier rewrote while the build ran as
current against the build's rows. The harness reads it from ClickHouse with
the watermark. An uploader with only a token, such as a CI job that runs
`scip_to_delta.py --producer scip-java`, reads it from `code.repos`: the
entry's `indexed_at` is the `git_head` row's time (`YYYY-MM-DD HH:MM:SS`,
UTC), converted to Unix seconds. That time dates only the commit `git_head`
names, so the upload's `--commit` is that commit. The converter reads the
source of every document to bound its call edges, under `--source-root`, else
the index's `project_root`: the directory at `--commit` that the index's
document paths are relative to. For one module's scip-java index converted
with `--path-prefix`, that is the module directory; for an index
`semanticdb_to_scip.py --prefix` merged, the repository checkout. A document
whose source the root does not hold carries no call edges, and the converter
prints one warning with their count and the root it read.
The path lists are NUL-separated, as every harness's are (`git_paths`).

A module's producer failure (scip-java nonzero, a merge failure) fails the
pass BEFORE anything uploads — nothing advances, the next pass retries the
whole window. The root `mvn install` failing fails a Scala-only module
unconditionally: the root build is its only payload producer, and the payloads
it left, if any, cover part of the module — a mixed module's payloads come
from scip-java's own build. A module without semanticdb
payloads after a successful build simply indexes Java-only (the plugin is
not declared). A window of deletions only emits the tombstones without a
rebuild; a window with no JVM change at all uploads one empty delta so the
watermark still advances. A window that changes or deletes a pom carries every
tracked JVM source, since a pom reaches modules outside its directory (a child
names its parent by `<relativePath>`) and the pass builds the same modules either
way. A full backfill emits only the tracked JVM files
— scip-java also indexes what javac compiles out of untracked derived
sources, and those rows would never be re-emitted or tombstoned. Each
`pom.xml` directory is a module; a module of `pom` packaging (a reactor's root,
a parent) compiles nothing, so it claims no source and the harness runs no
build there. An upload builds only a module the entry keeps a source of: one
whose sources all lie outside the entry's `path_prefixes` or are refused by its
path denylist (`exclude` globs, and the built-in `vendor/` and `build/` rules
when `LOOM_CODE_INGEST_DENYLIST_BUILTIN` is on) is a skip line, since the apply
drops every row of those paths, and gets no scip-java build of its own. The
root `mvn install` still builds every module the root pom's `<modules>` lists,
refused or not: when a refused one fails there (an IT fixture's pom Maven
cannot resolve), the failed install fails every kept Scala-only module, and a
kept module that resolves a sibling the install left out fails its own build.
Such a module belongs outside the root pom's `<modules>`. A tree with JVM
sources and no `pom.xml` at all fails the pass.
One rule retires compiler rows: a Java or Scala source of the pass's change
list (every tracked source in a full run) that the pass index holds no
document for (its pom deleted, a source outside every module, compiler
excludes, a moved source directory, a module without the SemanticDB plugin)
is retired: the delta lists it as deleted, which tombstones its compiler rows
and leaves the fast tier's. A source a deleted pom left outside every module is
retired by every pass whose change list holds it.
scip-java writes its own Java payloads to `--targetroot` in the build's
temporary directory, so the payload scan of a module's `target/` reads only
what the Scala plugin (or a declared `semanticdb-javac`) wrote there. The
`MODULES` env runs named modules only (exempt from that retirement), in
`DELTA_OUT` mode only: an upload refuses it before reading the store, since the
watermark would pass the other modules.
A 431-file Scala module converts its 293,714 occurrences in about 3 s. The
pass needs `mvn`, a JDK 11+, and the protobuf runtime the converter already
needs.
