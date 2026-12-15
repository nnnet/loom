#!/usr/bin/env bash
# JVM compiler-tier pass: one index for the whole checkout, one delta, one
# batch. Each `pom.xml` directory's scip-java output (scip-java drives a
# single module's Maven build — from a multi-module root it builds but writes
# no index) and each module's semanticdb-scalac documents merge into the pass
# index, the module's directory prefixed onto every document path, so the
# delta's paths are repository-relative like the parser tier's. The root
# `mvn install -DskipTests` puts sibling artifacts in the local repository
# where a module's build resolves them, and emits the .semanticdb files
# wherever a pom declares the plugin. Every build runs in a worktree of the
# indexed commit under the pass's temp dir, never in the checkout, except in job
# mode, where the checkout is the tier's own.
#
# One batch means the watermark advances only when the whole window applied —
# a partial application cannot strand an un-indexed module behind an advanced
# watermark — and any producer failure fails the pass before anything uploads
# (the python tier's model), so the next pass retries the whole window.
#
#   upload mode   run_jvm_delta.sh <checkout> <loom_url> [org] [namespace]
#   DELTA_OUT     DELTA_OUT=/path/delta.json run_jvm_delta.sh <checkout> <base|--full> <head>
#                 offline output: index, convert, write the JSON delta; no
#                 upload, no watermark read.
#   job mode      JVM_JOB=1 DELTA_OUT=/path/delta.json run_jvm_delta.sh <checkout> <base|--full> <head>
#                 the in-server worker's mode, inside one repository job: the
#                 builds run directly in <checkout>, which the worker moved to
#                 <head> and cleaned; no worktree, no build-job helper.
#
# The build commands (mvn, scip-java) run the repository's own build code:
# they never see LOOM_API_KEY — the writer credential stays with the
# uploader. A window with no JVM change uploads one empty delta (the
# watermark still advances); a module's missing semanticdb payloads (no
# plugin declared) are a skip line, Java-only indexing.
#
# Every path list is NUL-separated (`git_paths`), so a name holding a
# newline or a tab is carried whole.
#
# Env: LOOM_API_KEY (writer; upload mode), SCIP_JAVA (the scip-java command:
#      a launcher on PATH or the release jar's), MAVEN (mvn), PYTHON (venv
#      python), MODULES (offline output only: a newline list of module dirs
#      to run instead of every pom.xml; the delta still covers the whole
#      window), JVM_BUILD_TIMEOUT (the seconds each Maven or scip-java job
#      may run, default 7200), JVM_JOB (job mode), JVM_M2 (the Maven local
#      repository, default one in the pass's temp dir). In job mode the builds
#      see this script's environment, so these reach them too: MAVEN_USER_HOME
#      (the Maven wrapper's distributions), JVM_HEAP_MB (the heap of every JVM
#      the build starts, default 4096), JVM_OWN_HOME (HOME belongs to this
#      pass, so jvm_env.sh may write the relay settings there).
set -euo pipefail

# shellcheck source=lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
# Every git command that writes in the checkout's repository: no repack inside
# a fetch, as the workers do, and no hook. A relative core.hooksPath (husky's
# .husky) names a tracked file of the indexed repository, and lefthook or
# pre-commit hooks run commands from its tracked config: a hook runs outside
# the build sandbox with this script's whole environment.
CHECKOUT_GIT=(-c gc.auto=0 -c maintenance.auto=false -c core.hooksPath=/dev/null)

CHECKOUT=$(absolute_dir "${1:?checkout path}")
# An offline delta carries no indexed_at: no delta-file reader applies a
# version-3 delta, and an upload of one without indexed_at fails before any row.
INDEXED_AT=0
SCIP_JAVA=${SCIP_JAVA:-scip-java}
MAVEN=${MAVEN:-mvn}
JVM_JOB=${JVM_JOB:-}
if [[ -n "$JVM_JOB" && -z "${DELTA_OUT:-}" ]]; then
  echo "jvm harness: JVM_JOB runs inside a repository job and writes DELTA_OUT; it never uploads" >&2
  exit 2
fi

if [[ -n "${DELTA_OUT:-}" ]]; then
  BASE=${2:?base sha or --full}
  [[ "$BASE" == "--full" ]] && BASE=""
  HEAD_SHA=${3:?head sha}
  LOOM_BASE_URL=""
  ORG=""
  NS=""
  KEEP="" # no entry: every module builds
else
  LOOM_BASE_URL=${2:?loom url}
  # Optional: address one configured repo entry (multi-repo). Defaults to the
  # scalar LOOM_CODE_ORG / LOOM_CODE_NAMESPACE.
  ORG_ARG=${3:-}
  NS_ARG=${4:-}
  # A partial module selection cannot advance the repository-wide watermark:
  # modules outside MODULES keep their changed sources unindexed at head. It is
  # safe only for offline output, where the caller owns what it does with the
  # delta; an upload refuses it before reading the store or fetching.
  if [[ -n "${MODULES:-}" ]]; then
    echo "jvm harness: MODULES selects part of the tree — use DELTA_OUT for offline output, or omit it for an upload" >&2
    exit 2
  fi
  # watermark read needs the server package + .env — run from the loom root,
  # NOT the checkout (a cwd of the indexed repo can import neither).
  # One read: org, namespace, watermark (org/namespace MUST reach the
  # converter — a namespace-scoped writer token 403s on a body without
  # them; the transport then checks GLOBAL roles), the fast tier's git_head
  # (the commit this pass indexes — the checkout's own HEAD says nothing
  # about it), the entry's bare clone, whether the entry names `jvm` as its
  # producer or an extra one (an entry that does not gets no pass), and when
  # the fast tier reached git_head, on the clock of
  # the server process that wrote the fast tier's rows (the one that also
  # stamps code_files.created_at). That time is the delta's indexed_at, which
  # the apply writes as the watermark's time: a file the fast tier rewrites
  # for a later commit while the build runs reads as stale against it. Last,
  # the entry's keep rules as JSON: its path prefixes and the path denylist
  # the apply refuses rows by (`denylist_for`), which pick the modules to
  # build. Each field ends in a NUL, so a name or path holding a space stays
  # one field and an empty field keeps its place. An entry another Loom
  # instance indexes ends the read with a non-zero exit, and with it the
  # script: this host fetches nothing for it.
  (
    cd "$LOOM_ROOT" && ORG_ARG="$ORG_ARG" NS_ARG="$NS_ARG" "$PYTHON" - <<PYEOF
import asyncio, dataclasses, json, os
from server.core.ch import get_client
from server.settings import settings
async def m():
    c = get_client(); await c.connect()
    from server.code.store.index import CodeRepo
    from server.code.domain.index.repos import (
        INDEXED_ELSEWHERE,
        configured_repos,
        externally_indexed,
    )
    from server.code.app.index.denylist import denylist_for
    from server.code.app.index.repo_registry import read_registry_or_exit
    await read_registry_or_exit("run_jvm_delta")
    repo = CodeRepo()
    org = os.environ.get("ORG_ARG") or settings.code_org
    ns = os.environ.get("NS_ARG") or settings.code_namespace
    cfg = next((r for r in configured_repos() if r.org == org and r.namespace == ns), None)
    if externally_indexed(cfg):
        # this host holds no mirror and no checkout of it: stop before the script
        # reaches git, whatever head the entry's state still names
        raise SystemExit(
            f"run_jvm_delta: {cfg.label} {INDEXED_ELSEWHERE}: run it on that instance"
        )
    from server.code.domain.index.state import written_at
    state = await repo.all_state(org, ns)
    wm = (state.get("scip_commit_jvm") or {}).get("value")
    head = (state.get("git_head") or {}).get("value")
    indexed_at = written_at(state.get("git_head")) if head else 0
    bare = os.path.abspath(cfg.git_dir or settings.code_git_dir) if cfg else ""
    producer = cfg.scip_producer if cfg else ""
    extras = tuple(cfg.scip_extra_producers) if cfg else ()
    # only an explicit jvm opt-in, whatever the primary tier is: no build file infers it
    tier = "jvm" if producer == "jvm" or "jvm" in extras else ""
    keep = {}
    if cfg:
        keep = {"path_prefixes": list(cfg.path_prefixes), **dataclasses.asdict(denylist_for(cfg))}
    fields = (org, ns, wm or "", head or "", bare, tier, indexed_at, json.dumps(keep))
    print(*fields, sep="\0", end="\0")
    await c.disconnect()
asyncio.run(m())
PYEOF
  ) >"$WORK/identity"
  mapfile -d '' -t IDENT <"$WORK/identity"
  ORG=${IDENT[0]} NS=${IDENT[1]} BASE=${IDENT[2]} HEAD_SHA=${IDENT[3]}
  BARE=${IDENT[4]} TIER=${IDENT[5]} INDEXED_AT=${IDENT[6]} KEEP=${IDENT[7]}
  if [[ "$TIER" != "jvm" ]]; then
    echo ">> $NS: the entry names no jvm producer — no jvm tier"
    exit 0
  fi
  if [[ -z "$HEAD_SHA" ]]; then
    echo ">> $NS: git_head not seeded — nothing to index yet"
    exit 0
  fi
  if [[ "$BASE" == "$HEAD_SHA" ]]; then
    echo ">> jvm tier current at $HEAD_SHA — nothing to do"
    exit 0
  fi
  # Fetch git_head into the checkout's repository, where the pass's worktree
  # takes it from; the checkout itself is never moved. The bare clone is the
  # fetch source the workers use; when this host user cannot read it (it
  # belongs to the server's uid), the checkout's own origin serves the same
  # commits.
  if ! git -C "$CHECKOUT" cat-file -e "$HEAD_SHA^{commit}" 2>/dev/null; then
    SOURCE=origin
    if [[ -n "$BARE" ]] && git -C "$BARE" rev-parse --git-dir >/dev/null 2>&1; then
      SOURCE=$BARE
    fi
    # a remote that refuses a bare-SHA want still serves it through its branches
    env -u LOOM_API_KEY git -C "$CHECKOUT" "${CHECKOUT_GIT[@]}" fetch --quiet --recurse-submodules=no "$SOURCE" "$HEAD_SHA" \
      || env -u LOOM_API_KEY git -C "$CHECKOUT" "${CHECKOUT_GIT[@]}" fetch --quiet --recurse-submodules=no "$SOURCE"
  fi
fi
command -v "$SCIP_JAVA" >/dev/null || {
  echo "scip-java not found (SCIP_JAVA=$SCIP_JAVA)" >&2
  exit 2
}

# Every build in the pass installs into one local repository: the root build
# publishes sibling artifacts there for module builds to resolve.
M2="${JVM_M2:-$WORK/m2}"
mkdir -p "$M2"

# jvm_opts <tmp>: every JVM of the next build gets a heap and <tmp> as its temporary
# directory: JVMs read neither TMPDIR nor the job's memory; maxmem reaches the javac
# Maven forks. It replaces an inherited MAVEN_OPTS, and jvm_env.sh adds user.home and
# the relay after it.
jvm_opts() {
  local tmp=$1 heap=${JVM_HEAP_MB:-4096}
  mkdir -p "$tmp"
  export MAVEN_OPTS="-Xmx${heap}m -Djava.io.tmpdir=$tmp -Dmaven.repo.local=$M2 -Dmaven.compiler.maxmem=${heap}m"
  export SCIP_JAVA_OPTS="-Xmx${heap}m -Djava.io.tmpdir=$tmp"
}
# the per-module builds of job mode share one directory, inside the one job
if [[ -n "$JVM_JOB" ]]; then jvm_opts "$WORK/jtmp"; fi

# run_build <cwd> <work> <command...>: one repository-controlled build step
# (mvn, scip-java). Job mode is already a repository job, the worker's: the step
# runs there directly, behind jvm_env.sh. Any other mode makes it a repository job
# of its own (jvm_build.py), which honours LOOM_CODE_SANDBOX_REQUIRED itself, since
# nothing runs the harness inside one. It runs from the Loom root in this
# script's environment, so the deployment's settings resolve as the identity
# read's do; the build sees only the helper's allowlist of that environment.
# Inside the sandbox only the tree, <work> and the Maven cache are writable to
# it, so the pass's lists and index stay out of its reach. A host without the
# sandbox, and without LOOM_CODE_SANDBOX_REQUIRED, runs it as a plain child
# process of this user.
run_build() {
  local cwd=$1 work=$2
  shift 2
  if [[ -n "$JVM_JOB" ]]; then
    (cd "$cwd" && bash "$HARNESS_DIR/jvm_env.sh" "$@")
    return
  fi
  (cd "$LOOM_ROOT" && "$PYTHON" "$HARNESS_DIR/jvm_build.py" \
    --cwd "$cwd" --checkout "$TREE" --readonly "$GIT_COMMON" --writable "$work" \
    --m2 "$M2" --timeout "${JVM_BUILD_TIMEOUT:-7200}" -- "$@")
}

# parent_dir <path>: the directory a repository path sits in, "." at the root.
parent_dir() {
  if [[ "$1" == */* ]]; then printf '%s' "${1%/*}"; else printf '.'; fi
}

# a window's base must be a commit here, or the window reads empty
if [[ -n "$BASE" && "$BASE" != "--full" ]]; then
  require_base "$BASE" "$CHECKOUT"
fi

if ! git -C "$CHECKOUT" cat-file -e "$HEAD_SHA^{commit}" 2>/dev/null; then
  echo "jvm harness: commit $HEAD_SHA is not in $CHECKOUT" >&2
  exit 2
fi

# head_files <pathspec...>: HEAD_SHA's files that match, as git_paths lists
# them, read from the commit before any worktree exists: a diff from the empty
# tree takes the same pathspecs as ls-files.
EMPTY_TREE=$(git -C "$CHECKOUT" hash-object -t tree /dev/null)
head_files() {
  git_paths -C "$CHECKOUT" diff --name-only -z --no-renames --end-of-options \
    "$EMPTY_TREE" "$HEAD_SHA" -- "$@"
}

# A window with no JVM change at all: no module would contribute, and without
# a batch the watermark never reaches head — each pass would rebuild the root
# build again. An upload carries one empty delta (the python tier's
# mechanism), whose apply moves the watermark; offline output writes none.
# The window and its exits read the two commits alone: a pass that builds
# nothing checks nothing out.
if [[ -n "$BASE" ]]; then
  (cd "$CHECKOUT" && window_files "$WORK" "$BASE" "$HEAD_SHA" '*.java' '*.scala' 'pom.xml' '**/pom.xml')
  if [[ ! -s "$WORK/changed.txt" && ! -s "$WORK/deleted.txt" ]]; then
    echo ">> no jvm changes in $BASE..$HEAD_SHA — advancing watermark via empty delta"
    if [[ -n "${DELTA_OUT:-}" ]]; then exit 0; fi
    : >"$WORK/index.scip"
    convert_delta --indexed-at "$INDEXED_AT" --index "$WORK/index.scip" --commit "$HEAD_SHA" --base "$BASE" \
      --changed-files "$WORK/changed.txt" --deleted-files "$WORK/deleted.txt" --producer scip-jvm
    exit 0
  fi
  # A pom can change what the compiler emits from UNCHANGED sources
  # (declaring or removing the semanticdb plugin, compiler excludes), and not
  # only below it: a child names its parent by <relativePath>, anywhere in the
  # tree. A changed or deleted pom puts every tracked JVM source in the change
  # list, so each document is re-emitted and the retirement rule after the
  # merge retires a source no build documents any more, one a deleted pom left
  # outside every module included. The pass builds the same modules either way;
  # only the delta grows.
  if grep -qzE '(^|/)pom\.xml$' "$WORK/changed.txt" "$WORK/deleted.txt"; then
    head_files '*.java' '*.scala' >>"$WORK/changed.txt"
    LC_ALL=C sort -zu "$WORK/changed.txt" -o "$WORK/changed.txt"
  fi
  CHANGE_LIST=$WORK/changed.txt
  # no changed file can yield a document (a docs file): a full rebuild's
  # output would be discarded by the filter. Deletions still tombstone; a
  # source-less window advances.
  if ! grep -qzE '\.(java|scala)$' "$WORK/changed.txt"; then
    if [[ -s "$WORK/deleted.txt" ]]; then
      echo ">> deletions only in $BASE..$HEAD_SHA — tombstones, no rebuild"
    else
      echo ">> no jvm source changes in $BASE..$HEAD_SHA — advancing watermark via empty delta"
      # offline output: no delta, and nothing advances
      if [[ -n "${DELTA_OUT:-}" ]]; then exit 0; fi
    fi
    : >"$WORK/index.scip"
    convert_delta --indexed-at "$INDEXED_AT" --index "$WORK/index.scip" --commit "$HEAD_SHA" --base "$BASE" \
      --changed-files "$WORK/changed.txt" --deleted-files "$WORK/deleted.txt" --producer scip-jvm
    exit 0
  fi
else
  echo ">> no scip_commit_jvm watermark — full jvm backfill"
  # a full run emits only the tracked JVM files: scip-java also indexes what
  # javac compiles out of untracked derived sources (target/generated-sources),
  # and those rows would land and never be re-emitted or tombstoned
  head_files '*.java' '*.scala' >"$WORK/tracked.txt"
  : >"$WORK/deleted.txt" # the retirement rule adds to it; a MODULES run leaves it empty
  # every tracked source is the change list, so the retirement rule after the
  # merge still retires one no build documents (a module without the plugin)
  CHANGE_LIST=$WORK/tracked.txt
fi

# Every source compiles from scratch, so each payload a scan finds is this pass's
# output: a reused checkout's target/ keeps the payloads of an earlier build, which
# a build that emits none for a file (the plugin removed, an incremental compile
# that skipped it) would leave behind to be published at this commit. In job mode
# the tree is the tier's own checkout, which the worker moved to HEAD_SHA and
# cleaned before the job; the job cannot write its .git, so the harness only reads
# git there. Any other mode builds a worktree of HEAD_SHA under WORK, never the
# checkout itself, which keeps its tracked files, its local edits and its build
# output: the harness deletes nothing in it.
if [[ -n "$JVM_JOB" ]]; then
  TREE=$CHECKOUT
  at=$(git -C "$TREE" rev-parse HEAD)
  if [[ "$at" != "$HEAD_SHA" ]]; then
    echo "jvm harness: the checkout is at $at, not $HEAD_SHA" >&2
    exit 2
  fi
else
  TREE="$WORK/tree"
  env -u LOOM_API_KEY git -C "$CHECKOUT" "${CHECKOUT_GIT[@]}" worktree add --quiet --detach "$TREE" "$HEAD_SHA"
  on_exit "git -C $(printf '%q' "$CHECKOUT") $(printf '%q ' "${CHECKOUT_GIT[@]}")worktree remove --force $(printf '%q' "$TREE") >/dev/null 2>&1"
  # The worktree's metadata lives in the checkout's repository: a build reads it
  # (a plugin that records the commit) and never writes it.
  GIT_COMMON=$(cd "$CHECKOUT" && cd "$(git rev-parse --git-common-dir)" && pwd)
fi

# Each pom.xml directory is a module. A module deleted with its last source is
# not in this list — its files ride the window's deletions, and the pass delta
# tombstones them.
git_paths -C "$TREE" ls-files -z -- '*.java' '*.scala' >"$WORK/jvm_files.txt"
jvm_files=$(path_count "$WORK/jvm_files.txt")
if [[ -n "${MODULES:-}" ]]; then
  mapfile -t DIRS <<<"$MODULES"
else
  mapfile -d '' -t DIRS < <(
    git_paths -C "$TREE" ls-files -z -- '**/pom.xml' 'pom.xml' \
      | while IFS= read -r -d '' m; do printf '%s\0' "$(parent_dir "$m")"; done | LC_ALL=C sort -zu
  )
fi
# JVM sources and no pom at all (an sbt or Gradle build, or a Maven build whose
# last pom was deleted): the Maven harness has nothing to build, and failing
# holds the watermark rather than retiring every source. A source outside every
# module in a tree that has one is not built, and the retirement rule retires it.
if ((jvm_files > 0 && ${#DIRS[@]} == 0)); then
  echo "jvm harness: JVM sources and no pom.xml in the tree — nothing for the Maven harness to build" >&2
  exit 1
fi

# An upload builds only the modules the entry keeps a source of: the apply drops
# every row of a path outside the entry's prefixes or refused by its denylist
# (an `exclude` glob, or `vendor/` with LOOM_CODE_INGEST_DENYLIST_BUILTIN on), so
# such a module's own build is wasted, and its failure (an IT fixture's pom)
# would fail every pass. The root install below still builds every module the
# root pom lists, refused or not. kept.txt: the tracked sources the entry
# keeps, sorted for `comm`.
if [[ -n "$KEEP" ]]; then
  (cd "$LOOM_ROOT" && KEEP="$KEEP" "$PYTHON" -c '
import json, os, sys
from server.code.app.index.denylist import Denylist, takes_path
rules = json.loads(os.environ["KEEP"])
prefixes = tuple(rules.pop("path_prefixes"))
deny = Denylist(**{k: tuple(v) if isinstance(v, list) else v for k, v in rules.items()})
for name in sys.stdin.buffer.read().split(b"\0")[:-1]:
    if takes_path(prefixes, deny, name.decode("utf-8", "surrogateescape"), declared=False):
        sys.stdout.buffer.write(name + b"\0")
' <"$WORK/jvm_files.txt" | LC_ALL=C sort -z) >"$WORK/kept.txt"
fi

# The root build: sibling artifacts into the local repository (a module's
# scip-java build resolves them from there, not from the reactor), and the
# .semanticdb files wherever a pom declares the plugin. It builds every module
# the root pom lists, those the entry refuses included: one that fails there
# fails every Scala-only module, and a module that resolves a sibling the failed
# install left out fails its own build. A tree without JVM sources skips it —
# no module below has anything to index either.
ROOT_BUILD_OK=1
if ((jvm_files > 0)); then
  if ! run_build "$TREE" "$(mktemp -d)" "$MAVEN" -B -ntp install -DskipTests \
    >"$WORK/mvn.log" 2>&1; then
    echo "jvm harness: the root mvn install failed ($(tail -1 "$WORK/mvn.log")); it builds every module the root pom lists, kept or not, and a Scala-only module, or one that resolves a sibling it left out, fails the pass" >&2
    ROOT_BUILD_OK=0
  fi
fi

INDEX="$WORK/index.scip"
FAIL=""
# Each conversion writes its own part of the pass index, and one merge at the
# end reads every part once: a path a later part holds wins.
PARTS="$WORK/index.d"
mkdir -p "$PARTS"
PART_N=0
# new_part: the next part's path, into PART.
new_part() {
  PART_N=$((PART_N + 1))
  PART=$(printf '%s/%06d.scip' "$PARTS" "$PART_N")
}

# module_sources <dir>: the module's own Java and Scala sources, NUL-separated: its
# subtree minus the subtrees of the modules nested under it (for the root,
# every other module's). A reactor's root pom holds none of its modules' files
# (a root that counted them would build them twice: scip-java at the root
# writes no index, and the Scala documents would merge unprefixed), and a
# parent never tombstones a live child's sources.
module_sources() {
  local dir=$1 other specs
  specs=("$dir/*.java" "$dir/*.scala")
  [[ "$dir" == "." ]] && specs=("*.java" "*.scala")
  for other in "${DIRS[@]}"; do
    [[ "$other" == "$dir" || "$other" == "." ]] && continue
    if [[ "$dir" == "." || "$other" == "$dir/"* ]]; then
      specs+=(":!:$other/")
    fi
  done
  git_paths -C "$TREE" ls-files -z -- "${specs[@]}"
}

# One module's documents into the pass index. A producer failure fails the
# pass (nothing uploads; the next pass retries the whole window) — a partial
# upload would advance the watermark past an un-indexed module.
build_module() {
  local dir=$1 work prefix coord pkg ver packaging
  # the module's maven coordinate (the Scala symbols carry it) and packaging; no
  # single quote inside: the snippet is shell-single-quoted
  coord=$("$PYTHON" -c '
import sys, xml.etree.ElementTree as ET
try:
    root = ET.parse(sys.argv[1]).getroot()
    g = root.findtext("{*}groupId") or root.findtext("{*}parent/{*}groupId") or ""
    a = root.findtext("{*}artifactId") or ""
    v = root.findtext("{*}version") or root.findtext("{*}parent/{*}version") or "0.0.0"
    print((g or "jvm") + ":" + (a or "index"), v, root.findtext("{*}packaging") or "jar")
except Exception:  # a malformed pom must not kill the module: the fallback stands
    print("jvm:index", "0.0.0", "jar")
' "$TREE/$dir/pom.xml" 2>/dev/null || true)
  [[ -n "$coord" ]] || coord="jvm:index 0.0.0 jar"
  read -r pkg ver packaging <<<"$coord"
  # Maven compiles nothing for pom packaging (a reactor's root, a parent): the
  # module has no sources of its own, so one a deleted child pom left in its
  # tree is built by no module and the retirement rule retires it.
  if [[ "$packaging" == "pom" ]]; then
    echo "skip $dir (pom packaging)"
    return 0
  fi
  work=$(mktemp -d)
  # A RETURN trap stays set once the function returns, where `work` is unset:
  # it clears itself.
  trap 'rm -rf "$work"; trap - RETURN' RETURN
  prefix=$dir
  [[ "$dir" == "." ]] && prefix=""
  # one listing of the module's sources gives its counts and the keep check
  module_sources "$dir" | LC_ALL=C sort -z >"$WORK/module_sources.txt"
  local n_java n_scala
  n_java=$(grep -zc '\.java$' "$WORK/module_sources.txt" || true)
  n_scala=$(grep -zc '\.scala$' "$WORK/module_sources.txt" || true)
  if ((n_java == 0 && n_scala == 0)); then
    echo "skip $dir (no JVM sources)"
    return 0
  fi
  if [[ -n "$KEEP" ]]; then
    local n_kept
    n_kept=$(LC_ALL=C comm -z -12 "$WORK/kept.txt" "$WORK/module_sources.txt" | tr -cd '\0' | wc -c)
    if ((n_kept == 0)); then
      echo "skip $dir (the entry keeps none of its sources)"
      return 0
    fi
  fi
  # scip-java drives the module's own Maven build (its clean verify re-runs
  # the scala compile, so the .semanticdb files are in place after it). It
  # never sees the writer token. Exiting 0 without an index is a Scala-only
  # module's norm; a module with Java sources and no index is a failure. Its
  # own Java payloads go to <work>, not to the module's default
  # target/semanticdb-targetroot, where the Scala payload scan would read them.
  if ((n_java > 0)); then
    if run_build "$TREE/$dir" "$work" "$SCIP_JAVA" index --build-tool=Maven \
      --targetroot "$work/semanticdb-targetroot" \
      --output "$work/mod.scip" >"$work/scip-java.log" 2>&1 \
      && [[ -e "$work/mod.scip" ]]; then
      new_part
      if ! "$PYTHON" "$HARNESS_DIR/semanticdb_to_scip.py" \
        --sourceroot "$TREE" --out "$PART" --merge-from "$work/mod.scip" \
        --prefix "$prefix" >"$work/merge.log" 2>&1; then
        echo "fail $dir: index merge failed: $(tail -1 "$work/merge.log")" >&2
        FAIL=1
        return 0
      fi
    else
      echo "fail $dir: scip-java failed: $(tail -1 "$work/scip-java.log" 2>&1)" >&2
      FAIL=1
      return 0
    fi
  fi
  if ((n_scala > 0 && n_java == 0 && ROOT_BUILD_OK == 0)); then
    # the root build is this module's only payload producer, and it failed:
    # the payloads it left, if any, cover part of the module. Failing holds
    # the watermark; the next pass retries the window.
    echo "fail $dir: the root build failed and this Scala-only module's payloads cannot be refreshed" >&2
    FAIL=1
    return 0
  fi
  # The Scala documents join the module's scip-java ones in the pass index
  # (scip-java emits .java, the converter .scala: a path never comes from
  # both). No payloads where no pom declares the plugin: Java-only, a skip
  # line.
  local semdir tracked_file
  local -a semdirs=()
  while IFS= read -r -d '' semdir; do
    semdirs+=("$semdir")
  done < <(
    # Only a build's own target/ output is a payload. A tracked fixture
    # under META-INF/semanticdb is repository data, not compiler output.
    cd "$TREE/$dir" && find . -type d -path '*META-INF/semanticdb' -print0 | LC_ALL=C sort -z \
      | grep -zE '(^|/)target/' \
      | while IFS= read -r -d '' cand; do
        skip=0
        # `find` starts in $TREE/$dir, so $cand is relative to that
        # module; DIRS entries are repository-relative. A child module's
        # directory relative to this module is the DIRS entry with the
        # current module's prefix removed.
        for other in "${DIRS[@]}"; do
          [[ "$other" == "$dir" || "$other" == "." ]] && continue
          local_rel=$other
          if [[ "$dir" != "." && "$other" == "$dir/"* ]]; then
            local_rel=${other#"$dir"/}
          elif [[ "$dir" != "." ]]; then
            continue # a sibling is outside this module's tree
          fi
          if [[ "$cand" == "./$local_rel/"* ]]; then
            skip=1
            break
          fi
        done
        if ((skip == 0)); then printf '%s\0' "$cand"; fi
      done
  )
  # File-level, not directory-level: a directory can hold a tracked fixture
  # beside fresh output. Each tracked payload file is skipped; the rest
  # convert.
  for semdir in "${semdirs[@]}"; do
    local -a excludes=()
    while IFS= read -r -d '' tracked_file; do
      excludes+=(--exclude "$TREE/$tracked_file")
    done < <(git_paths -C "$TREE" ls-files -z -- "$dir/${semdir#./}/")
    new_part
    if ! (cd "$TREE/$dir" && "$PYTHON" "$HARNESS_DIR/semanticdb_to_scip.py" \
      --sourceroot "$TREE" --semanticdb-dir "$semdir" \
      --package-name "$pkg" --package-version "$ver" \
      --out "$PART" --prefix "$prefix" "${excludes[@]}" \
      >"$work/converter.log" 2>&1); then
      echo "fail $dir: semanticdb conversion failed: $(tail -1 "$work/converter.log")" >&2
      FAIL=1
      return 0
    fi
  done

  if ((n_scala > 0 && ${#semdirs[@]} == 0)); then
    echo "skip $dir: no semanticdb payloads (is the plugin declared? Java-only)"
  fi
}

for dir in "${DIRS[@]}"; do
  build_module "$dir"
done
if [[ -n "$FAIL" ]]; then
  echo "jvm harness: a module's producer failed — nothing uploaded, the window retries" >&2
  exit 1
fi
PART_FILES=("$PARTS"/*.scip)
if [[ -e "${PART_FILES[0]}" ]]; then
  MERGE_ARGS=()
  for part in "${PART_FILES[@]}"; do MERGE_ARGS+=(--merge-from "$part"); done
  if ! "$PYTHON" "$HARNESS_DIR/semanticdb_to_scip.py" --sourceroot "$TREE" --out "$INDEX" \
    --paths-out "$WORK/indexed.txt" "${MERGE_ARGS[@]}" >"$WORK/merge.log" 2>&1; then
    echo "jvm harness: the pass index merge failed: $(tail -1 "$WORK/merge.log")" >&2
    exit 1
  fi
else
  : >"$INDEX"
  : >"$WORK/indexed.txt"
fi

# The one retirement rule: a Java or Scala source of the pass's change list
# that the pass index holds no document for retires, whatever kept it out
# (its pom deleted, a source outside every module, compiler <excludes>, a
# moved source directory, a module without the SemanticDB plugin): its earlier
# compiler rows would otherwise read as current. The apply tombstones only
# the compiler tier's rows of a deleted path; the fast tier's stay. A failed
# module never gets here: the pass exited above. A MODULES run builds part of
# the tree, so the rest of its window has no document by design.
if [[ -z "${MODULES:-}" ]]; then
  LC_ALL=C comm -z -23 <(grep -zE '\.(java|scala)$' "$CHANGE_LIST" | LC_ALL=C sort -zu) \
    <(LC_ALL=C sort -zu "$WORK/indexed.txt") >>"$WORK/deleted.txt"
  LC_ALL=C sort -zu "$WORK/deleted.txt" -o "$WORK/deleted.txt"
fi

# upload mode addresses the entry the watermark was read for (ORG / NS)
convert_delta --indexed-at "$INDEXED_AT" --index "$INDEX" --commit "$HEAD_SHA" ${BASE:+--base "$BASE"} \
  --changed-files "$CHANGE_LIST" --deleted-files "$WORK/deleted.txt" \
  --source-root "$TREE" --producer scip-jvm
