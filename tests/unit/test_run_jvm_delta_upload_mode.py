"""run_jvm_delta.sh in upload mode indexes the namespace's git_head, not
wherever its checkout was left: it fetches git_head into the checkout's
repository (from the bare clone when readable, else the checkout's origin) and
builds a worktree of it, leaving the checkout as it was, stays quiet when the
watermark is already there, leaves alone an entry that names no jvm
producer, builds one index for the whole pass (the builds run as repository jobs
and never see the writer token), and fails the whole pass when a module's
producer fails. In job mode, the in-server worker's, it builds in the checkout
itself, which must be at head, with no worktree and no build job, and gives every
JVM a heap and a temporary directory. The server-side reads are a stub `python`
that answers the identity line; the build helper is the real one on a host
without the sandbox; scip-java and mvn run as stubs."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import xml.etree.ElementTree as ET
from datetime import datetime
from pathlib import Path
from unittest.mock import AsyncMock

import pytest

from server.code.app.index import repo_registry
from server.code.app.index.denylist import Denylist, denylist_for
from server.code.domain.index import repos as repo_entries
from server.code.store import index as store_index
from server.core import ch
from server.settings import settings
from tests.unit.code_fixtures import repo_config

_SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "scip_harness" / "run_jvm_delta.sh"

_FAKE_PYTHON = """#!/usr/bin/env bash
# the path-list filter, the pom reader and the build helper are real; the
# converters and the identity query are stubbed
if [[ "$1" == *utf8_paths.py || "$1" == "-c" ]]; then exec "__REAL_PYTHON__" "$@"; fi
if [[ "$1" == *jvm_build.py ]]; then
  # The real helper, in the directory the harness runs it from, on a host
  # without the sandbox: it starts the build as a plain child with its
  # allowlisted environment, or refuses it when the sandbox is required.
  log="$(dirname "$0")/../calls"
  echo "JVM BUILD JOB in $PWD" >>"$log"
  prev=""
  for arg in "$@"; do
    [[ "$arg" == "--" ]] && break
    [[ "$prev" == "--checkout" ]] && echo "JVM BUILD TREE $arg" >>"$log"
    [[ "$prev" == "--writable" ]] && echo "JVM BUILD WRITABLE $arg" >>"$log"
    prev=$arg
  done
  exec "__REAL_PYTHON__" -c '
import runpy, sys
sys.path.insert(0, "__LOOM_ROOT__")
from server.code.app.index import sandbox
sandbox._available = False
sys.argv = sys.argv[1:]
runpy.run_path(sys.argv[0], run_name="__main__")
' "$@"
fi
if [[ "$1" == "-" ]]; then
  cat >/dev/null
  if [[ -n "${FAKE_IDENT_EXIT:-}" ]]; then echo "identity failed" >&2; exit "$FAKE_IDENT_EXIT"; fi
  # FAKE_IDENT holds the fields `|`-separated; the read gives each NUL-terminated
  IFS='|' read -ra fields <<<"$FAKE_IDENT"
  printf '%s\\0' "${fields[@]}"
  exit 0
fi
echo "py $(basename "$1") $*" >>"$(dirname "$0")/../calls"
prefix="" out="" paths_out="" semdir="" merge=()
declare -A excluded=()
while [[ $# -gt 0 ]]; do
  # the lists are NUL-separated: one logged line a path
  if [[ "$1" == "--changed-files" ]]; then tr '\\0' '\\n' <"$2" | sed 's/^/changed /' >>"$(dirname "$0")/../calls"; fi
  if [[ "$1" == "--deleted-files" ]]; then tr '\\0' '\\n' <"$2" | sed 's/^/deleted /' >>"$(dirname "$0")/../calls"; fi
  if [[ "$1" == "--prefix" ]]; then prefix=$2; fi
  if [[ "$1" == "--merge-from" ]]; then merge+=("$2"); fi
  if [[ "$1" == "--semanticdb-dir" ]]; then semdir=$2; fi
  if [[ "$1" == "--exclude" ]]; then excluded["$2"]=1; fi
  if [[ "$1" == "--out" ]]; then out=$2; fi
  if [[ "$1" == "--paths-out" ]]; then paths_out=$2; fi
  shift
done
# An index here is its documents' paths, NUL-terminated: a converter writes the
# index it names, the merged ones' paths under its prefix, and lists them when
# asked. A semanticdb tree adds one document per Scala payload it does not
# exclude (the real converter keeps Scala documents only), at the source path
# the payload is named for.
if [[ -n "$out" ]]; then
  {
    for m in "${merge[@]}"; do
      while IFS= read -r -d '' doc; do printf '%s\\0' "${prefix:+$prefix/}$doc"; done <"$m"
    done
    if [[ -n "$semdir" ]]; then
      while IFS= read -r -d '' f; do
        [[ -n "${excluded["$PWD/${f#./}"]+set}" ]] && continue
        rel=${f#*META-INF/semanticdb/}
        printf '%s\\0' "${prefix:+$prefix/}${rel%.semanticdb}"
      done < <(find "$semdir" -name '*.scala.semanticdb' -print0)
    fi
  } >"$out"
  if [[ -n "$paths_out" ]]; then cp "$out" "$paths_out"; fi
fi
"""
_FAKE_PYTHON = _FAKE_PYTHON.replace("__REAL_PYTHON__", sys.executable).replace(
    "__LOOM_ROOT__", str(_SCRIPT.parents[2])
)

# The index it writes holds a document for every Java source under the module's
# directory (the fake converter reads an index as its paths, NUL-terminated).
_FAKE_SCIP_JAVA = """#!/usr/bin/env bash
echo "scip-java $*" >>"$(dirname "$0")/../calls"
[[ -n "${LOOM_API_KEY:-}" ]] && echo "TOKEN LEAK scip-java" >>"$(dirname "$0")/../calls"
while [[ $# -gt 0 ]]; do
  [[ "$1" == "--output" ]] && find . -name '*.java' -not -path '*/target/*' -printf '%P\\0' >"$2"
  shift
done
"""

# The Scala route's build stub: a root install that leaves a .semanticdb payload
# for every Scala source under its module's target/, named for the source's
# module-relative path, as the semanticdb-scalac plugin would. A source belongs
# to the nearest module above it.
_FAKE_MVN = """#!/usr/bin/env bash
echo "mvn $*" >>"$(dirname "$0")/../calls"
[[ -n "${LOOM_API_KEY:-}" ]] && echo "TOKEN LEAK mvn" >>"$(dirname "$0")/../calls"
while IFS= read -r pom; do
  mod=$(dirname "$pom")
  mkdir -p "$mod/target/classes/META-INF/semanticdb"
  while IFS= read -r src; do
    owner=$(dirname "$src")
    while [[ ! -e "$owner/pom.xml" ]]; do owner=$(dirname "$owner"); done
    [[ "$owner" == "$mod" ]] || continue
    payload="$mod/target/classes/META-INF/semanticdb/${src#"$mod"/}.semanticdb"
    mkdir -p "$(dirname "$payload")" && : >"$payload"
  done < <(find "$mod" -name '*.scala' -not -path '*/target/*')
done < <(find . -name pom.xml -not -path "*/target/*")
"""


_POM = """<project xmlns="http://maven.apache.org/POM/4.0.0">
  <modelVersion>4.0.0</modelVersion>
  <groupId>com.example</groupId>
  <artifactId>__ARTIFACT__</artifactId>
  <version>0.1.0</version>
</project>
"""


def _git(cwd: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-C", str(cwd), *args], check=True, capture_output=True, text=True
    ).stdout.strip()


def _commit(work: Path, text: str, name: str) -> str:
    (work / "pom.xml").write_text(_POM)
    (work / name).write_text(text)
    _git(work, "add", "pom.xml", name)
    _git(work, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", text)
    return _git(work, "rev-parse", "HEAD")


def _commit_all(work: Path, message: str) -> str:
    _git(work, "add", "-A")
    _git(work, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", message)
    return _git(work, "rev-parse", "HEAD")


def _bins(
    tmp_path: Path,
    *,
    mvn: str = _FAKE_MVN,
    scip_java: str = _FAKE_SCIP_JAVA,
    python: str = _FAKE_PYTHON,
) -> Path:
    """The stub `python`, `scip-java` and `mvn` in `tmp_path/bin`, which log to
    `tmp_path/calls`."""
    bins = tmp_path / "bin"
    bins.mkdir(exist_ok=True)
    for name, body in (("python", python), ("scip-java", scip_java), ("mvn", mvn)):
        (bins / name).write_text(body)
        (bins / name).chmod(0o755)
    return bins


def _harness(
    bins: Path,
    *args: str,
    script: Path = _SCRIPT,
    cwd: Path | None = None,
    unset: tuple[str, ...] = (),
    **env: str,
) -> subprocess.CompletedProcess[str]:
    """The script with `args` and the stub bins in `bins`, in this process's
    environment less the names in `unset`, plus `env`."""
    full = {name: value for name, value in os.environ.items() if name not in unset}
    full |= {
        "PYTHON": str(bins / "python"),
        "SCIP_JAVA": str(bins / "scip-java"),
        "MAVEN": str(bins / "mvn"),
        **env,
    }
    return subprocess.run(
        ["bash", str(script), *args], env=full, cwd=cwd, capture_output=True, text=True
    )


def _offline_pass(
    tmp_path: Path, work: Path, base: str, head: str, **env: str
) -> subprocess.CompletedProcess[str]:
    """An offline pass over `work` from `base` (or `--full`) to `head` with the stub
    bins under `tmp_path`, writing `tmp_path/delta.json`."""
    env = {"DELTA_OUT": str(tmp_path / "delta.json"), **env}
    return _harness(tmp_path / "bin", str(work), base, head, **env)


def _offline(tmp_path: Path, work: Path, base: str, head: str, **env: str) -> str:
    """An `_offline_pass` that succeeds; the stubs' call log."""
    done = _offline_pass(tmp_path, work, base, head, **env)
    assert done.returncode == 0, done.stderr
    return (tmp_path / "calls").read_text()


def _repos(tmp_path: Path, name: str, text: str, second_file: str = "") -> dict[str, object]:
    """A bare clone at c1 and a checkout cloned from it, plus the stub bins.
    `second_file`: the file the second commit touches instead of `name` (a
    docs-only window exercises the watermark's advance path)."""
    work = tmp_path / "work"
    work.mkdir()
    _git(work, "init", "-q", "-b", "main")
    c1 = _commit(work, text, name)
    bare = tmp_path / "repo.git"
    subprocess.run(["git", "clone", "-q", "--bare", str(work), str(bare)], check=True)
    checkout = tmp_path / "checkout"
    subprocess.run(["git", "clone", "-q", str(bare), str(checkout)], check=True)
    c2 = _commit(work, text.upper(), second_file or name)
    _git(work, "push", "-q", str(bare), "main")
    return {
        "c1": c1,
        "c2": c2,
        "bare": bare,
        "checkout": checkout,
        "bin": _bins(tmp_path),
        "calls": tmp_path / "calls",
    }


@pytest.fixture
def repos(tmp_path: Path) -> dict[str, object]:
    return _repos(tmp_path, "a.java", "class A {}\n")


@pytest.fixture
def scala_repos(tmp_path: Path) -> dict[str, object]:
    return _repos(tmp_path, "a.scala", "object A {}\n")


def _script(r: dict[str, object], *args: str, **extra: str) -> subprocess.CompletedProcess[str]:
    """The script with the stub bins, `extra` in its env, no ambient DELTA_OUT."""
    default = (str(r["checkout"]), "http://loom", "org", "code-x")
    return _harness(
        Path(str(r["bin"])),
        *(args or default),
        unset=("DELTA_OUT", "DELTA_OUT_DIR"),
        **{"LOOM_API_KEY": "k", **extra},
    )


# When the fast tier reached git_head, as the identity read gives it.
_REACHED_AT = 1_760_000_000
# The keep rules of an entry that keeps the whole tree.
_KEEP_ALL = json.dumps({"path_prefixes": [""]})


def _ident(wm: object, head: object, bare: object, tier: str = "jvm", keep: str = _KEEP_ALL) -> str:
    """The identity read's fields as the stub `python` takes them: org, namespace,
    watermark, git_head, bare clone, tier, indexed_at and the keep rules,
    `|`-separated, an empty field for one the state does not hold."""
    fields = ("org", "code-x", str(wm), str(head), str(bare), tier, str(_REACHED_AT), keep)
    return "|".join(fields)


def _run(
    r: dict[str, object], *, wm: str, head: str, bare: str, tier: str = "jvm"
) -> tuple[str, str]:
    done = _script(r, FAKE_IDENT=_ident(wm, head, bare, tier))
    done.check_returncode()
    calls = Path(str(r["calls"]))
    return done.stdout, calls.read_text() if calls.exists() else ""


def test_an_upload_indexes_git_head_and_leaves_the_checkout_with_its_edits(repos) -> None:
    """The checkout sits at c1 with an uncommitted edit to a tracked file: the pass
    builds c2, the worktree's commit, and the checkout keeps its HEAD and its edit."""
    checkout = Path(str(repos["checkout"]))
    (checkout / "a.java").write_text("class A { int localEdit; }\n")
    bins = Path(str(repos["bin"]))
    (bins / "scip-java").write_text(
        _FAKE_SCIP_JAVA + 'sed "s/^/built /" a.java >>"$(dirname "$0")/../calls"\n'
    )
    out, calls = _run(repos, wm=str(repos["c1"]), head=str(repos["c2"]), bare=str(repos["bare"]))
    assert "current" not in out
    assert _git(checkout, "rev-parse", "HEAD") == repos["c1"]
    assert (checkout / "a.java").read_text() == "class A { int localEdit; }\n"
    assert "built CLASS A {}" in calls  # c2's text, not c1's nor the edit
    assert f"--commit {repos['c2']}" in calls
    assert f"--base {repos['c1']}" in calls
    # the module prefix is baked into the pass index at merge time, not at
    # convert time
    assert "--prefix" in calls
    assert "changed a.java" in calls
    assert "scip-java index" in calls


def test_the_watermark_at_git_head_is_current_wherever_the_checkout_sits(repos) -> None:
    out, calls = _run(repos, wm=str(repos["c2"]), head=str(repos["c2"]), bare=str(repos["bare"]))
    assert f"jvm tier current at {repos['c2']}" in out
    assert calls == ""


def test_an_entry_naming_no_jvm_producer_gets_no_jvm_pass(repos) -> None:
    """An entry whose producers name no jvm tier, inferred or another tier's (the
    identity read gives an empty tier for both), is neither fetched into nor built."""
    out, calls = _run(
        repos, wm=str(repos["c1"]), head=str(repos["c2"]), bare=str(repos["bare"]), tier=""
    )
    assert "names no jvm producer" in out
    assert calls == ""
    assert _git(Path(str(repos["checkout"])), "rev-parse", "HEAD") == repos["c1"]


def test_an_unseeded_git_head_indexes_nothing(repos) -> None:
    out, calls = _run(repos, wm="", head="", bare=str(repos["bare"]))
    assert "git_head not seeded" in out
    assert calls == ""


def test_scala_sources_run_the_build_and_the_semanticdb_converter(scala_repos) -> None:
    out, calls = _run(
        scala_repos,
        wm=str(scala_repos["c1"]),
        head=str(scala_repos["c2"]),
        bare=str(scala_repos["bare"]),
    )
    assert "mvn " in calls
    assert "semanticdb_to_scip.py" in calls
    assert "scip-java index" not in calls


def test_a_scala_pass_logs_no_line_per_payload_or_source(tmp_path: Path) -> None:
    """The payload scan, the conversion and the retirement print no line per
    directory, file or source: a pass over a module of many Scala sources, each
    with its payload, names none of them on either stream, so the output of a
    pass over a large tree is its failures and skips."""
    r = _repos(tmp_path, "a.scala", "object A {}\n")
    checkout = Path(str(r["checkout"]))
    (checkout / "src").mkdir()
    sources = [f"src/Source{i:02d}.scala" for i in range(12)]
    for name in sources:
        (checkout / name).write_text(f"object {Path(name).stem}\n")
    _git(checkout, "add", "src")
    _git(checkout, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "many")
    head = _git(checkout, "rev-parse", "HEAD")
    # one payload per source, named for its module-relative path as the plugin names it
    (Path(str(r["bin"])) / "mvn").write_text(
        "#!/usr/bin/env bash\n"
        'echo "mvn $*" >>"$(dirname "$0")/../calls"\n'
        "find . -name '*.scala' -not -path '*/target/*' | while IFS= read -r f; do\n"
        '  out="target/classes/META-INF/semanticdb/${f#./}.semanticdb"\n'
        '  mkdir -p "$(dirname "$out")" && : >"$out"\n'
        "done\n"
    )
    done = _script(r, FAKE_IDENT=_ident(r["c1"], head, r["bare"]))
    done.check_returncode()
    calls = Path(str(r["calls"])).read_text()
    assert "semanticdb_to_scip.py" in calls
    assert all(f"changed {name}" in calls for name in sources)  # every source was in the pass
    for name in ["a.scala", *sources]:
        assert Path(name).name not in done.stderr + done.stdout


def test_delta_out_mode_converts_without_uploading(repos) -> None:
    delta = Path(str(repos["calls"])).parent / "delta.json"
    done = _script(repos, str(repos["checkout"]), "--full", str(repos["c1"]), DELTA_OUT=str(delta))
    done.check_returncode()
    calls = Path(str(repos["calls"])).read_text()
    assert f"--dry-run {delta}" in calls  # one delta for the whole pass
    assert "--loom-url" not in calls
    assert "--path-prefix" not in calls  # module prefixes are baked into the index


def _ident_snippet() -> str:
    """The Python the script runs for the entry's identity, as written in it."""
    text = _SCRIPT.read_text()
    start = text.index('"$PYTHON" - <<PYEOF\n') + len('"$PYTHON" - <<PYEOF\n')
    return text[start : text.index("\nPYEOF", start)]


@pytest.fixture
def identity(monkeypatch):
    """`identity(entries, state)` gives the identity read `entries` as the configured
    repos and `state` as the store's rows, for `org`/`code-x`; it returns the store."""

    def install(entries, state=None):
        repo = AsyncMock()
        repo.all_state.return_value = state or {}
        monkeypatch.setattr(store_index, "CodeRepo", lambda: repo)
        monkeypatch.setattr(ch, "get_client", lambda: AsyncMock())
        monkeypatch.setattr(repo_entries, "configured_repos", lambda: list(entries))
        monkeypatch.setattr(repo_registry, "read_registry", AsyncMock(return_value=True))
        monkeypatch.setenv("ORG_ARG", "org")
        monkeypatch.setenv("NS_ARG", "code-x")
        return repo

    return install


@pytest.mark.parametrize(
    ("producer", "extras", "tier"),
    [
        ("", (), ""),
        ("", ("jvm",), "jvm"),
        ("jvm", (), "jvm"),
        ("jvm", ("python",), "jvm"),
        ("go", (), ""),
        ("typescript", (), ""),
        ("python", (), ""),
        ("python", ("jvm",), "jvm"),
        ("", ("python",), ""),  # an inferred primary with python extras names no jvm tier
        ("clang", (), ""),
    ],
)
def test_only_an_entry_naming_jvm_gets_the_jvm_pass(
    identity, capsys, producer, extras, tier
) -> None:
    """The identity read gives the jvm tier to an entry that names `jvm` as its
    producer or an extra one, whatever its other tiers are; an entry naming another
    producer, or none (no build file infers the jvm tier), gets an empty tier and no pass."""
    identity(
        [
            repo_config(
                org="org", namespace="code-x", scip_producer=producer, scip_extra_producers=extras
            )
        ]
    )

    exec(_ident_snippet(), {})

    assert capsys.readouterr().out.split("\0")[5] == tier


def test_the_identity_read_of_a_namespace_without_an_entry_gives_no_tier(identity, capsys) -> None:
    """A namespace no configured entry names reads as one without a jvm tier, so the
    script stops before it reads the keep rules it has none of."""
    identity([])

    exec(_ident_snippet(), {})

    assert capsys.readouterr().out.split("\0")[5:8] == ["", "0", "{}"]


def test_the_identity_read_gives_when_the_fast_tier_reached_git_head(identity, capsys) -> None:
    """The delta's indexed_at is git_head's write time on the clock of the server that
    wrote it, not the harness host's: the watermark's time then says which fast-tier
    rows the build saw."""
    reached = datetime(2026, 12, 1, 9, 30, 5)  # naive UTC, as ClickHouse returns it
    identity(
        [repo_config(org="org", namespace="code-x", scip_producer="jvm")],
        {
            "git_head": {"value": "b" * 40, "updated_at": reached},
            "scip_commit_jvm": {"value": "a" * 40, "updated_at": datetime(2026, 11, 30)},
        },
    )

    exec(_ident_snippet(), {})

    *fields, end = capsys.readouterr().out.split("\0")
    assert end == ""  # every field ends in a NUL
    org, ns, wm, head, _bare, tier, indexed_at, _keep = fields
    assert (org, ns, wm, head, tier) == ("org", "code-x", "a" * 40, "b" * 40, "jvm")
    assert int(indexed_at) == 1_796_117_405  # 2026-12-01T09:30:05Z


def test_the_identity_read_gives_the_rules_the_apply_keeps_paths_by(identity, capsys) -> None:
    """The last field is the entry's path prefixes and its path denylist as the apply
    builds it (`denylist_for`): the harness picks the modules to build by them."""
    cfg = repo_config(
        org="org",
        namespace="code-x",
        scip_producer="jvm",
        path_prefixes=("app/", "lib/"),
        exclude=("src/it/**",),
        include_contrib_paths=("contrib/x",),
    )
    identity([cfg])

    exec(_ident_snippet(), {})

    keep = json.loads(capsys.readouterr().out.split("\0")[7])
    assert keep.pop("path_prefixes") == ["app/", "lib/"]
    rules = Denylist(**{k: tuple(v) if isinstance(v, list) else v for k, v in keep.items()})
    assert rules == denylist_for(cfg)


def test_the_identity_read_keeps_a_field_holding_a_space_whole(identity, capsys) -> None:
    """Every field ends in a NUL: a bare clone under a directory name holding a space
    is one field, and the tier after it keeps its place."""
    identity(
        [
            repo_config(
                org="org", namespace="code-x", scip_producer="jvm", git_dir="/srv/bare clones/x.git"
            )
        ],
        {"git_head": {"value": "b" * 40, "updated_at": None}},
    )

    exec(_ident_snippet(), {})

    fields = capsys.readouterr().out.split("\0")
    assert fields[2:6] == ["", "b" * 40, "/srv/bare clones/x.git", "jvm"]


def test_an_upload_fetches_from_a_bare_clone_whose_path_holds_a_space(repos, tmp_path) -> None:
    """An entry whose bare clone sits under a directory name holding a space is
    fetched from that clone and built, not read as an entry naming no jvm producer.
    The checkout's origin is gone, so only the clone can serve git_head."""
    spaced = tmp_path / "bare clones" / "repo.git"
    spaced.parent.mkdir()
    shutil.move(str(repos["bare"]), spaced)
    out, calls = _run(repos, wm=str(repos["c1"]), head=str(repos["c2"]), bare=str(spaced))
    assert "names no jvm producer" not in out
    assert "scip-java index" in calls
    assert f"--commit {repos['c2']}" in calls


def test_an_upload_carries_the_identity_read_s_time_as_indexed_at(repos) -> None:
    _out, calls = _run(repos, wm=str(repos["c1"]), head=str(repos["c2"]), bare=str(repos["bare"]))
    assert f"--indexed-at {_REACHED_AT} " in calls


def test_the_identity_read_loads_the_repository_registry_before_listing_entries(
    monkeypatch, capsys
) -> None:
    """The script runs in a fresh process, which has not read the self-service
    registry: `configured_repos` refuses until it is read, so the snippet reads
    it first. The registry and `configured_repos` are the real ones; only the
    store is a stub."""
    repo = AsyncMock()
    repo.all_state.return_value = {}
    repo.registry_rows.return_value = [
        {
            "org": "org",
            "namespace": "code-x",
            "repo": "acme/x",
            "git_branch": "main",
            "active": 1,
            "row_kind": "page",
            "scip_producer": "jvm",
        }
    ]
    monkeypatch.setattr(store_index, "CodeRepo", lambda *a: repo)
    monkeypatch.setattr(ch, "get_client", lambda: AsyncMock())
    monkeypatch.setattr(settings, "code_self_service_enabled", True)
    repo_registry.reset_for_tests()
    monkeypatch.setenv("ORG_ARG", "org")
    monkeypatch.setenv("NS_ARG", "code-x")

    try:
        exec(_ident_snippet(), {})
    finally:
        repo_registry.reset_for_tests()

    # the jvm tier comes from the registry row: with no entry the read gives an empty tier
    assert capsys.readouterr().out.split("\0")[5] == "jvm"


def test_an_entry_another_instance_indexes_stops_the_identity_read(identity) -> None:
    """This host holds no mirror and no checkout of an entry another Loom instance
    indexes: the identity read exits non-zero before the script reaches git."""
    repo = identity(
        [repo_config(org="org", namespace="code-x", scip_producer="jvm", indexer="external")]
    )

    with pytest.raises(SystemExit, match=r"^run_jvm_delta: .* is indexed by another Loom"):
        exec(_ident_snippet(), {})
    repo.all_state.assert_not_called()


def test_a_name_holding_a_newline_reaches_the_converter_whole(tmp_path: Path) -> None:
    """The path lists are NUL-separated end to end: a tracked source whose name holds
    a newline is one name in the converter's list, not two."""
    work = tmp_path / "w"
    work.mkdir()
    _git(work, "init", "-q", "-b", "main")
    (work / "pom.xml").write_text(_POM.replace("__ARTIFACT__", "root"))
    (work / "A.java").write_text("class A {}\n")
    (work / "odd\nname.java").write_text("class B {}\n")
    _git(work, "add", "-A")
    _git(work, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "init")
    head = _git(work, "rev-parse", "HEAD")
    keep_list = _FAKE_PYTHON.replace(
        'echo "py $(basename "$1") $*"',
        'for a in "$@"; do [[ "$prev" == "--changed-files" ]] && cp "$a" "$(dirname "$0")/../changed.list"; prev=$a; done\n'
        'echo "py $(basename "$1") $*"',
    )
    _bins(tmp_path, python=keep_list)
    _offline(tmp_path, work, "--full", head)
    listed = (tmp_path / "changed.list").read_bytes()
    assert sorted(n for n in listed.split(b"\0") if n) == [b"A.java", b"odd\nname.java"]


def test_a_failed_identity_read_stops_the_script_before_indexing(repos) -> None:
    """When the identity step exits non-zero (an unreadable registry, an
    unreachable ClickHouse), the script stops: no converter runs on an empty
    identity line."""
    done = _script(repos, FAKE_IDENT_EXIT="1")
    calls = Path(str(repos["calls"]))
    assert done.returncode != 0
    assert "identity failed" in done.stderr
    assert "converter" not in (calls.read_text() if calls.exists() else "")


def test_an_unreadable_registry_stops_the_identity_read(monkeypatch) -> None:
    """With the registry unreadable the snippet exits non-zero and names why,
    rather than guessing which entries are configured."""
    monkeypatch.setattr(ch, "get_client", lambda: AsyncMock())
    monkeypatch.setattr(repo_registry, "read_registry", AsyncMock(return_value=False))

    with pytest.raises(SystemExit, match=r"^run_jvm_delta: .*could not be read; retry$"):
        exec(_ident_snippet(), {})


def _coord_snippet() -> str:
    """The coordinate reader the script runs per module, as written in it."""
    text = _SCRIPT.read_text()
    start = text.index("""coord=$("$PYTHON" -c '""") + len("""coord=$("$PYTHON" -c '""")
    return text[start : text.index("\n' ", start)]


@pytest.mark.parametrize(
    ("pom", "want"),
    [
        (
            "tests/fixtures/scip_jvm/reactor/java-mod/pom.xml.template",
            "com.example:java-mod 0.1.0 jar",
        ),
        ("tests/fixtures/scip_jvm/reactor/pom.xml.template", "com.example:reactor 0.1.0 pom"),
    ],
)
def test_the_coordinate_reader_reads_a_module_pom(monkeypatch, capsys, pom: str, want: str) -> None:
    """The snippet the script runs per module gives the coordinate the Scala
    symbols carry and the packaging that says whether the module compiles."""
    monkeypatch.setattr(sys, "argv", ["reader", str(Path(__file__).resolve().parents[2] / pom)])
    exec(_coord_snippet(), {})
    assert capsys.readouterr().out.strip() == want


def test_the_coordinate_reader_reads_a_pom_without_the_maven_namespace(
    monkeypatch, capsys, tmp_path
) -> None:
    """Maven reads a pom that declares no namespace, and so does the reader: an
    aggregator written that way is still pom packaging."""
    pom = tmp_path / "pom.xml"
    pom.write_text(
        "<project><groupId>g</groupId><artifactId>a</artifactId><version>1</version>"
        "<packaging>pom</packaging></project>"
    )
    monkeypatch.setattr(sys, "argv", ["reader", str(pom)])
    exec(_coord_snippet(), {})
    assert capsys.readouterr().out.strip() == "g:a 1 pom"


def test_the_coordinate_reader_falls_back_on_an_unreadable_pom(
    monkeypatch, capsys, tmp_path
) -> None:
    broken = tmp_path / "pom.xml"
    broken.write_text("<project")
    monkeypatch.setattr(sys, "argv", ["reader", str(broken)])
    exec(_coord_snippet(), {})
    assert capsys.readouterr().out.strip() == "jvm:index 0.0.0 jar"


@pytest.fixture
def docs_repos(tmp_path: Path) -> dict[str, object]:
    return _repos(tmp_path, "a.java", "class A {}\n", second_file="readme.txt")


def test_a_window_without_jvm_changes_advances_the_watermark_with_an_empty_delta(
    docs_repos,
) -> None:
    """Every module would skip (nothing JVM changed), and without a batch the
    watermark never reaches head — each pass would rebuild the root build and
    walk the modules again. The pass uploads one empty delta, the mechanism
    the python tier uses."""
    r = docs_repos
    out, calls = _run(r, wm=str(r["c1"]), head=str(r["c2"]), bare=str(r["bare"]))
    assert "no jvm changes" in out
    assert "scip-java" not in calls  # nothing was indexed
    assert "--changed-files" in calls  # the empty delta carried the window
    assert "changed " not in calls


def test_a_window_without_jvm_changes_writes_no_delta_in_offline_mode(docs_repos) -> None:
    """Offline output reads no watermark and advances none: a window with no JVM
    change writes no delta at all."""
    r = docs_repos
    # offline output needs the head commit in the checkout, not the checkout at it
    _git(Path(str(r["checkout"])), "fetch", "-q", "origin")
    delta = Path(str(r["calls"])).parent / "delta.json"
    done = _script(r, str(r["checkout"]), str(r["c1"]), str(r["c2"]), DELTA_OUT=str(delta))
    done.check_returncode()
    assert not delta.exists()
    calls = Path(str(r["calls"]))
    assert not calls.exists() or calls.read_text() == ""


def test_a_module_whose_producer_fails_fails_the_whole_pass(tmp_path: Path) -> None:
    """One module's producer failure fails the pass before anything uploads:
    a partial upload would advance the watermark past the failed module and
    the next run would see the head as complete. Nothing converts, nothing
    uploads, the window retries."""
    work = tmp_path / "work"
    work.mkdir()
    _git(work, "init", "-q", "-b", "main")
    for mod, src in (("m1", "class A {}\n"), ("m2", "class B {}\n")):
        (work / mod).mkdir()
        (work / mod / "pom.xml").write_text(_POM.replace("__ARTIFACT__", mod))
        (work / mod / "a.java").write_text(src)
    _git(work, "add", "-A")
    _git(work, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "init")
    head = _git(work, "rev-parse", "HEAD")
    failer = _FAKE_SCIP_JAVA.replace(
        'echo "scip-java $*" >>"$(dirname "$0")/../calls"',
        'if [[ "$PWD" == */m2 ]]; then echo "boom" >&2; exit 1; fi\necho "scip-java $*" >>"$(dirname "$0")/../calls"',
    )
    _bins(tmp_path, scip_java=failer)
    delta = tmp_path / "delta.json"
    done = _offline_pass(tmp_path, work, "--full", head)
    assert done.returncode != 0
    assert "fail m2: scip-java failed" in done.stderr
    assert "a module's producer failed" in done.stderr
    calls = (tmp_path / "calls").read_text()
    assert "scip_to_delta.py" not in calls  # nothing converted or uploaded
    assert not delta.exists()
    assert "scip-java index" in calls  # the healthy module still built its part


def test_the_build_commands_never_see_the_writer_token(repos) -> None:
    """mvn and scip-java run the repository's own build code; the writer
    credential stays with the uploader."""
    _run(repos, wm=str(repos["c1"]), head=str(repos["c2"]), bare=str(repos["bare"]))
    calls = Path(str(repos["calls"])).read_text()
    assert "TOKEN LEAK" not in calls


def test_the_standard_nested_maven_layout_counts_and_prefixes(tmp_path: Path) -> None:
    """A module's sources live under src/main/java — the pathspec `*` crosses
    `/`, so the module's own count sees them and the merge prefixes the
    document path with the module directory."""
    work = tmp_path / "work"
    work.mkdir()
    _git(work, "init", "-q", "-b", "main")
    (work / "m2").mkdir()
    (work / "m2" / "pom.xml").write_text(_POM.replace("__ARTIFACT__", "m2"))
    (work / "m2" / "src" / "main" / "java").mkdir(parents=True)
    (work / "m2" / "src" / "main" / "java" / "A.java").write_text("class A {}\n")
    _git(work, "add", "-A")
    _git(work, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "init")
    head = _git(work, "rev-parse", "HEAD")
    _bins(tmp_path)
    calls = _offline(tmp_path, work, "--full", head)
    assert "scip-java index" in calls  # the nested sources were counted
    assert "--prefix m2" in calls  # and merged under the module directory
    assert "--changed-files" in calls  # the full run is bounded to tracked files


def test_every_conversion_writes_its_own_part_and_one_merge_reads_them(tmp_path: Path) -> None:
    """A module's scip-java output and its SemanticDB documents each go to a part of
    the pass index of their own, and one merge at the end reads every part in the
    order written: no conversion reads back the index the earlier ones built."""
    work = _payload_work(tmp_path, "parts-work", {"A.java": "class A {}\n"})
    (work / "lib").mkdir()
    (work / "lib" / "pom.xml").write_text(_POM.replace("__ARTIFACT__", "lib"))
    (work / "lib" / "B.scala").write_text("object B {}\n")
    _git(work, "add", "-A")
    _git(work, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "lib")
    head = _git(work, "rev-parse", "HEAD")
    _bins(tmp_path)
    lines = [line.split() for line in _offline(tmp_path, work, "--full", head).splitlines()]
    runs = [args for args in lines if args[:2] == ["py", "semanticdb_to_scip.py"]]
    *conversions, merge = runs
    parts = [args[args.index("--out") + 1] for args in conversions]
    assert [Path(p).name for p in parts] == ["000001.scip", "000002.scip", "000003.scip"]
    assert all(
        "--merge-from" not in args or args.count("--merge-from") == 1 for args in conversions
    )
    assert [merge[i + 1] for i, a in enumerate(merge) if a == "--merge-from"] == parts
    assert Path(merge[merge.index("--out") + 1]).name == "index.scip"


def test_a_deletions_only_window_tombstones_without_rebuilding(tmp_path: Path) -> None:
    """Every JVM change in the window is a deletion: no document to read, so
    the pass emits the tombstones without running the root build or any
    producer."""
    r = _repos(tmp_path, "a.java", "class A {}\n", second_file="readme.txt")
    checkout = Path(str(r["checkout"]))
    _git(checkout, "rm", "-q", "a.java")
    _git(checkout, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "gone")
    head = _git(checkout, "rev-parse", "HEAD")
    out, calls = _run(r, wm=str(r["c1"]), head=head, bare=str(r["bare"]))
    assert "deletions only" in out
    assert "scip-java index" not in calls  # no rebuild
    assert "mvn " not in calls
    assert "scip_to_delta.py" in calls  # the tombstone delta was converted


@pytest.mark.parametrize("window", ["docs only", "deletions only"])
def test_a_window_that_builds_nothing_checks_nothing_out(tmp_path: Path, window: str) -> None:
    """A docs-only window ends in an empty delta and a deletions-only one in a
    tombstone delta, both read from the two commits: the pass registers no
    worktree of the head commit, so it never pays for a checkout it does not
    build in."""
    r = _repos(tmp_path, "a.java", "class A {}\n", second_file="readme.txt")
    head = str(r["c2"])
    if window == "deletions only":
        checkout = Path(str(r["checkout"]))
        _git(checkout, "rm", "-q", "a.java")
        _git(checkout, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "gone")
        head = _git(checkout, "rev-parse", "HEAD")
    wrap = tmp_path / "git-bin"
    wrap.mkdir()
    log = tmp_path / "git-worktree.log"
    (wrap / "git").write_text(
        "#!/usr/bin/env bash\n"
        f'[[ " $* " == *" worktree "* ]] && echo "git $*" >>"{log}"\n'
        f'exec "{shutil.which("git")}" "$@"\n'
    )
    (wrap / "git").chmod(0o755)
    done = _script(
        r,
        FAKE_IDENT=_ident(r["c1"], head, r["bare"]),
        PATH=f"{wrap}:{os.environ['PATH']}",
    )
    done.check_returncode()
    assert "scip_to_delta.py" in Path(str(r["calls"])).read_text()  # the delta was written
    assert not log.exists(), log.read_text()


def test_a_scala_module_with_no_payloads_after_a_failed_root_build_fails_the_pass(
    tmp_path: Path,
) -> None:
    """The semanticdb payload production IS a Scala module's producer: the
    root build failing means its payloads are missing or stale, and skipping
    the module would advance the watermark past files that never indexed.
    The pass fails before anything uploads."""
    work = tmp_path / "work"
    work.mkdir()
    _git(work, "init", "-q", "-b", "main")
    (work / "pom.xml").write_text(_POM.replace("__ARTIFACT__", "root"))
    (work / "a.scala").write_text("object A {}\n")
    _git(work, "add", "-A")
    _git(work, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "init")
    head = _git(work, "rev-parse", "HEAD")
    broken_mvn = _FAKE_MVN.replace("mkdir -p", "exit 1\nmkdir -p")
    _bins(tmp_path, mvn=broken_mvn)
    delta = tmp_path / "delta.json"
    done = _offline_pass(tmp_path, work, "--full", head)
    assert done.returncode != 0
    assert "the root mvn install failed" in done.stderr  # not a skip: the pass goes on
    assert "cannot be refreshed" in done.stderr
    calls = (tmp_path / "calls").read_text()
    assert "scip_to_delta.py" not in calls  # nothing uploaded, the watermark holds
    assert not delta.exists()


def test_a_window_with_no_jvm_source_change_skips_the_rebuild(docs_repos) -> None:
    """A docs-only window rebuilds nothing: the pass emits an empty delta
    and advances the watermark — a full rebuild whose output the filter
    would discard is wasted work. A pom change is NOT this shape: it can
    change what the compiler emits from unchanged files and has its own
    test."""
    r = docs_repos
    work = Path(str(r["checkout"]))
    (work / "readme.txt").write_text("docs only\n")
    _git(work, "add", "readme.txt")
    _git(work, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "docs")
    head = _git(work, "rev-parse", "HEAD")
    out, calls = _run(r, wm=str(r["c1"]), head=head, bare=str(r["bare"]))
    assert "no jvm changes" in out
    assert "mvn " not in calls  # no rebuild
    assert "scip_to_delta.py" in calls  # the empty delta advances the watermark


def test_stale_payloads_after_a_failed_root_build_fail_the_pass(tmp_path: Path) -> None:
    """The root build is a Scala-only module's sole payload producer. When it
    fails, whatever sits in target may be stale from an earlier compile —
    found or not, the pass fails before anything uploads (the previous fix
    only failed the no-payload shape; a payload-writing failure advanced the
    watermark past the window's changed Scala files)."""
    work = tmp_path / "work"
    work.mkdir()
    _git(work, "init", "-q", "-b", "main")
    (work / "pom.xml").write_text(_POM.replace("__ARTIFACT__", "root"))
    (work / "a.scala").write_text("object A {}\n")
    _git(work, "add", "-A")
    _git(work, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "init")
    head = _git(work, "rev-parse", "HEAD")
    # a root build that leaves a payload behind AND fails
    # the root build leaves the payload behind AND fails — the stale shape
    # fail AFTER the payload has been written (stale payloads from an
    # earlier compile are exactly the shape this regression must catch)
    stale_mvn = _FAKE_MVN.replace(
        'done < <(find . -name pom.xml -not -path "*/target/*")',
        'done < <(find . -name pom.xml -not -path "*/target/*")\nexit 1',
    )
    _bins(tmp_path, mvn=stale_mvn)
    delta = tmp_path / "delta.json"
    done = _offline_pass(tmp_path, work, "--full", head)
    assert done.returncode != 0
    assert "cannot be refreshed" in done.stderr
    calls = (tmp_path / "calls").read_text()
    assert "semanticdb_to_scip.py" not in calls  # the stale payload was never converted
    assert "scip_to_delta.py" not in calls
    assert not delta.exists()


def test_jvm_sources_without_any_pom_fail_the_pass(tmp_path: Path) -> None:
    """A tree with JVM sources and no pom.xml at all (an sbt or Gradle build
    with the producer set) cannot be indexed by the Maven harness: the pass
    fails before any build, rather than retiring every source and advancing the
    watermark."""
    work = tmp_path / "work"
    work.mkdir()
    _git(work, "init", "-q", "-b", "main")
    (work / "a.scala").write_text("object A {}\n")
    head = _commit_all(work, "init")
    _bins(tmp_path)
    done = _offline_pass(tmp_path, work, "--full", head)
    assert done.returncode != 0
    assert "no pom.xml" in done.stderr
    assert not (tmp_path / "calls").exists()  # no build ran and no converter


def test_a_jvm_source_outside_every_module_is_retired(tmp_path: Path) -> None:
    """A module tree plus a JVM source under no pom: no build compiles it, so the
    pass retires its compiler rows as it does for any source no build documents,
    and the module's own source keeps its document."""
    work = tmp_path / "work"
    work.mkdir()
    _git(work, "init", "-q", "-b", "main")
    (work / "mod").mkdir()
    (work / "mod" / "pom.xml").write_text(_POM.replace("__ARTIFACT__", "mod"))
    (work / "mod" / "a.java").write_text("class A {}\n")
    (work / "stray.scala").write_text("object S {}\n")
    head = _commit_all(work, "init")
    _bins(tmp_path)
    calls = _offline(tmp_path, work, "--full", head)
    assert "deleted stray.scala" in calls
    assert "deleted mod/a.java" not in calls


def test_upload_mode_refuses_a_partial_module_selection(repos) -> None:
    """MODULES names a subset of the tree's modules. An upload under that
    selection emits documents at the repository head but leaves other
    modules' changed sources unindexed — and the applied batch advances the
    watermark past them. A partial selection is only safe for an offline
    output, where no watermark moves. The upload refuses it before reading the
    store (an identity read that would fail here) or fetching into the
    checkout."""
    r = repos
    done = _script(r, FAKE_IDENT_EXIT="1", MODULES="a-module")
    assert done.returncode == 2
    assert "MODULES" in done.stderr and "offline" in done.stderr
    assert "identity failed" not in done.stderr
    calls = Path(str(r["calls"]))
    assert not calls.exists() or calls.read_text() == ""


def test_offline_mode_allows_a_partial_module_selection(repos) -> None:
    r = repos
    delta = Path(str(r["calls"])).parent / "delta.json"
    done = _script(
        r,
        str(r["checkout"]),
        "--full",
        str(r["c1"]),
        DELTA_OUT=str(delta),
        MODULES=".",
    )
    done.check_returncode()
    calls = Path(str(r["calls"])).read_text()
    assert "--dry-run" in calls


def test_a_pom_only_change_reindexes_the_modules_it_touches(tmp_path: Path) -> None:
    """Enabling the semanticdb plugin in a pom makes the module's unchanged
    Scala sources indexable. A pom-only window must therefore emit the whole
    module's documents, not an empty delta that advances the watermark past
    sources whose rows never land."""
    work = tmp_path / "work"
    work.mkdir()
    _git(work, "init", "-q", "-b", "main")
    (work / "mod").mkdir()
    (work / "mod" / "pom.xml").write_text(_POM.replace("__ARTIFACT__", "mod"))
    (work / "mod" / "a.scala").write_text("object A {}\n")
    (work / "mod" / "b.scala").write_text("object B {}\n")
    _git(work, "add", "-A")
    _git(work, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "init")
    base = _git(work, "rev-parse", "HEAD")
    (work / "mod" / "pom.xml").write_text(
        _POM.replace("__ARTIFACT__", "mod").replace("0.1.0", "0.2.0")
    )
    _git(work, "add", "mod/pom.xml")
    _git(work, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "pom")
    head = _git(work, "rev-parse", "HEAD")
    _bins(tmp_path)
    calls = _offline(tmp_path, work, base, head)
    changed = calls.split("changed ", 1)[1].splitlines() if "changed " in calls else []
    assert "mod/src/main/java" not in str(changed)  # paths are tracked as written
    assert any(c.endswith("a.scala") for c in changed), changed
    assert any(c.endswith("b.scala") for c in changed), changed
    assert "semanticdb_to_scip.py" in calls  # the module was actually rebuilt


def test_a_root_pom_only_change_reindexes_the_whole_tree(tmp_path: Path) -> None:
    """A single-module tree keeps its pom at the root (dirname '.'). A
    plugin declaration or compiler setting there affects every source, so
    the pom-only window must expand to all of them — skipping dirname '.' is
    the common Maven layout being left unindexed."""
    work = tmp_path / "work"
    work.mkdir()
    _git(work, "init", "-q", "-b", "main")
    (work / "pom.xml").write_text(_POM.replace("__ARTIFACT__", "root"))
    (work / "a.scala").write_text("object A {}\n")
    (work / "b.java").write_text("class B {}\n")
    _git(work, "add", "-A")
    _git(work, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "init")
    base = _git(work, "rev-parse", "HEAD")
    (work / "pom.xml").write_text(_POM.replace("__ARTIFACT__", "root").replace("0.1.0", "0.2.0"))
    _git(work, "add", "pom.xml")
    _git(work, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "pom")
    head = _git(work, "rev-parse", "HEAD")
    _bins(tmp_path)
    calls = _offline(tmp_path, work, base, head)
    changed = calls.split("changed ", 1)[1].splitlines() if "changed " in calls else []
    assert any(c.endswith("a.scala") for c in changed), changed
    assert any(c.endswith("b.java") for c in changed), changed


def test_a_parent_module_does_not_convert_its_nested_modules_payloads(tmp_path: Path) -> None:
    """A parent with its own JVM sources and a child with SemanticDB must
    not convert the child's payloads under the parent's prefix: the chain
    map keeps the first (wrong) qualified name and cross-module edges bind
    to the parent-prefixed copy. The semanticdb walk excludes nested module
    trees, just as the source count does."""
    work = tmp_path / "work"
    work.mkdir()
    _git(work, "init", "-q", "-b", "main")
    (work / "pom.xml").write_text(_POM.replace("__ARTIFACT__", "root"))
    (work / "root.scala").write_text("object Root {}\n")
    (work / "child").mkdir()
    (work / "child" / "pom.xml").write_text(_POM.replace("__ARTIFACT__", "child"))
    (work / "child" / "child.scala").write_text("object Child {}\n")
    _git(work, "add", "-A")
    _git(work, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "init")
    head = _git(work, "rev-parse", "HEAD")
    _bins(tmp_path)
    calls = _offline(tmp_path, work, "--full", head)
    # the root's conversion must never name the child's semanticdb tree
    root_conversions = [line for line in calls.splitlines() if "semanticdb_to_scip.py" in line]
    for line in root_conversions:
        assert "child/" not in line, line
    assert any("--prefix child" in line for line in root_conversions)


def test_a_non_root_parent_does_not_convert_its_child_payloads(tmp_path: Path) -> None:
    """The semanticdb walk runs inside the module, so payload dirs are
    module-relative while DIRS is repository-relative. A non-root parent
    with its own sources must still exclude its child's payloads — the
    root-only comparison missed this and pinned the child's qualified names
    under the parent's prefix."""
    work = tmp_path / "work"
    work.mkdir()
    _git(work, "init", "-q", "-b", "main")
    (work / "parent").mkdir()
    (work / "parent" / "pom.xml").write_text(_POM.replace("__ARTIFACT__", "parent"))
    (work / "parent" / "root.scala").write_text("object Root {}\n")
    (work / "parent" / "child").mkdir()
    (work / "parent" / "child" / "pom.xml").write_text(_POM.replace("__ARTIFACT__", "child"))
    (work / "parent" / "child" / "child.scala").write_text("object Child {}\n")
    _git(work, "add", "-A")
    _git(work, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "init")
    head = _git(work, "rev-parse", "HEAD")
    _bins(tmp_path)
    calls = _offline(tmp_path, work, "--full", head)
    for line in calls.splitlines():
        if "semanticdb_to_scip.py" in line and "--prefix parent" in line:
            assert "--semanticdb-dir ./child/" not in line, line
    assert any("--prefix parent/child" in line for line in calls.splitlines())


def test_a_tree_whose_last_pom_is_deleted_fails_every_pass(tmp_path: Path) -> None:
    """The only pom is deleted while its source remains: the tree has JVM sources
    and no pom, so the deletion pass fails, and so does a later window that changes
    the source. Nothing is written and the watermark holds."""
    work = tmp_path / "deletion-work"
    work.mkdir()
    _git(work, "init", "-q", "-b", "main")
    (work / "mod").mkdir()
    (work / "mod" / "pom.xml").write_text(_POM.replace("__ARTIFACT__", "mod"))
    (work / "mod" / "A.java").write_text("class A {}\n")
    base = _commit_all(work, "init")
    (work / "mod" / "pom.xml").unlink()
    head = _commit_all(work, "pom gone")
    (work / "mod" / "A.java").write_text("class A { int n; }\n")
    later = _commit_all(work, "edit A")
    _bins(tmp_path)
    for window in ((base, head), (head, later)):
        done = _offline_pass(tmp_path, work, *window)
        assert done.returncode != 0, window
        assert "no pom.xml" in done.stderr
        assert not (tmp_path / "delta.json").exists()


def test_the_build_commands_see_only_an_allowlisted_environment(tmp_path: Path) -> None:
    """mvn and scip-java run repository-controlled build code. A deployment
    credential in the uploader's environment (a synthetic ClickHouse password
    here) must not reach them — the writer token was not the only secret."""
    work = tmp_path / "env-work"
    work.mkdir()
    _git(work, "init", "-q", "-b", "main")
    (work / "pom.xml").write_text(_POM.replace("__ARTIFACT__", "root"))
    (work / "A.java").write_text("class A {}\n")
    _git(work, "add", "-A")
    _git(work, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "init")
    head = _git(work, "rev-parse", "HEAD")
    leaky_mvn = _FAKE_MVN.replace(
        'echo "mvn $*" >>"$(dirname "$0")/../calls"',
        'echo "mvn $*" >>"$(dirname "$0")/../calls"\n[[ -n "${CLICKHOUSE_PASSWORD:-}" ]] && echo "CREDENTIAL LEAK mvn" >>"$(dirname "$0")/../calls"',
    )
    leaky_java = _FAKE_SCIP_JAVA.replace(
        'echo "scip-java $*" >>"$(dirname "$0")/../calls"',
        'echo "scip-java $*" >>"$(dirname "$0")/../calls"\n[[ -n "${CLICKHOUSE_PASSWORD:-}" ]] && echo "CREDENTIAL LEAK scip-java" >>"$(dirname "$0")/../calls"',
    )
    _bins(tmp_path, scip_java=leaky_java, mvn=leaky_mvn)
    calls = _offline(
        tmp_path, work, "--full", head, CLICKHOUSE_PASSWORD="synthetic-deployment-secret"
    )
    assert "CREDENTIAL LEAK" not in calls


# What a build may see: jvm_build.py's allowlist and what bash sets in every process
# it starts.
_BUILD_ENV_NAMES = {"PATH", "HOME", "JAVA_HOME", "MAVEN_OPTS", "LANG", "TMPDIR"} | {
    name
    for proxy in ("http_proxy", "https_proxy", "no_proxy", "all_proxy")
    for name in (proxy, proxy.upper())
}
_SHELL_NAMES = {"PWD", "OLDPWD", "SHLVL", "_"}


def test_an_upload_s_builds_see_no_variable_outside_the_allowlist(repos) -> None:
    """Upload mode holds the writer token and the deployment's own credentials (the
    ClickHouse password, a signing secret, a cloud key): mvn and scip-java run the
    repository's build code and see none of them, nor any other variable the
    allowlist does not name."""
    bins = Path(str(repos["bin"]))
    seen = bins.parent / "build-env"
    dump = f'env | cut -d= -f1 >>"{seen}"\n'
    for name, body in (("mvn", _FAKE_MVN), ("scip-java", _FAKE_SCIP_JAVA)):
        (bins / name).write_text(
            body.replace("#!/usr/bin/env bash\n", "#!/usr/bin/env bash\n" + dump)
        )
    r = repos
    done = _script(
        r,
        FAKE_IDENT=_ident(r["c1"], r["c2"], r["bare"]),
        LOOM_CH_PASSWORD="ch-secret",
        CLICKHOUSE_PASSWORD="ch-secret",
        LOOM_JWT_SECRET="jwt-secret",
        AWS_SECRET_ACCESS_KEY="cloud-secret",
        GITHUB_TOKEN="gh-secret",
    )
    done.check_returncode()
    names = set(seen.read_text().split())
    assert "scip-java index" in Path(str(r["calls"])).read_text()
    assert names - _BUILD_ENV_NAMES - _SHELL_NAMES == set()


def test_no_hook_of_the_checkout_runs_in_a_pass(tmp_path: Path) -> None:
    """The checkout's core.hooksPath names a tracked directory, as husky sets it, so
    its hooks are files of the indexed repository. A hook would run outside the
    build sandbox with the harness's whole environment, the ClickHouse password
    included: neither the upload's fetch nor the worktree an upload or an
    offline pass adds runs one."""
    marker = tmp_path / "hook-ran"
    work = tmp_path / "work"
    (work / ".hooks").mkdir(parents=True)
    _git(work, "init", "-q", "-b", "main")
    for hook in ("post-checkout", "reference-transaction"):
        (work / ".hooks" / hook).write_text(f'#!/usr/bin/env bash\nenv >>"{marker}.{hook}"\n')
        (work / ".hooks" / hook).chmod(0o755)
    _git(work, "add", ".hooks")
    c1 = _commit(work, "class A {}\n", "a.java")
    bare = tmp_path / "repo.git"
    subprocess.run(["git", "clone", "-q", "--bare", str(work), str(bare)], check=True)
    checkout = tmp_path / "checkout"
    subprocess.run(["git", "clone", "-q", str(bare), str(checkout)], check=True)
    _git(checkout, "config", "core.hooksPath", ".hooks")
    c2 = _commit(work, "class A { int b; }\n", "a.java")
    _git(work, "push", "-q", str(bare), "main")
    bins = _bins(tmp_path)
    upload = _harness(
        bins,
        str(checkout),
        "http://loom",
        "org",
        "code-x",
        unset=("DELTA_OUT", "DELTA_OUT_DIR"),
        LOOM_API_KEY="k",
        LOOM_CH_PASSWORD="ch-secret",
        FAKE_IDENT=_ident(c1, c2, bare),
    )
    assert upload.returncode == 0, upload.stderr
    assert "scip-java index" in (tmp_path / "calls").read_text()  # the pass built c2
    assert sorted(tmp_path.glob("hook-ran*")) == []
    _offline(tmp_path, checkout, c1, c2, LOOM_CH_PASSWORD="ch-secret")
    assert sorted(tmp_path.glob("hook-ran*")) == []


def test_a_deleted_parent_pom_does_not_retire_a_surviving_child_module(tmp_path: Path) -> None:
    """The parent pom is deleted, but the child module still has its own pom
    and its Java source is live: the child's source is rebuilt, not retired.
    `Root.java`, which no module claims any more, is retired on the deletion
    pass and again by a later window that changes it, which succeeds as the
    deletion pass did."""
    work = _payload_work(
        tmp_path,
        "parent-work",
        {
            "child/pom.xml": _POM.replace("__ARTIFACT__", "child"),
            "child/A.java": "class A {}\n",
            "Root.java": "class Root {}\n",
        },
    )
    base = _git(work, "rev-parse", "HEAD")
    (work / "pom.xml").unlink()
    head = _commit_all(work, "parent pom gone")
    _bins(tmp_path)
    text = _offline(tmp_path, work, base, head)
    assert "changed child/A.java" in text  # the live child is rebuilt
    assert "deleted child/A.java" not in text
    assert "deleted Root.java" in text
    for name in ("Root.java", "child/A.java"):
        (work / name).write_text("class Edited {}\n")
    later = _commit_all(work, "edit both")
    (tmp_path / "calls").unlink()
    text = _offline(tmp_path, work, head, later)
    assert "deleted Root.java" in text
    assert "deleted child/A.java" not in text


def test_offline_builds_install_into_the_pass_cache_not_the_host(tmp_path: Path) -> None:
    """DELTA_OUT mode builds without the sandbox helper, but Maven must still
    install into the pass's shared cache — a manual offline run must not
    write into the operator's ~/.m2."""
    work = tmp_path / "offline-work"
    work.mkdir()
    _git(work, "init", "-q", "-b", "main")
    (work / "pom.xml").write_text(_POM.replace("__ARTIFACT__", "root"))
    (work / "A.java").write_text("class A {}\n")
    _git(work, "add", "-A")
    _git(work, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "init")
    head = _git(work, "rev-parse", "HEAD")
    checking_mvn = _FAKE_MVN.replace(
        'echo "mvn $*" >>"$(dirname "$0")/../calls"',
        'echo "mvn $*" >>"$(dirname "$0")/../calls"\n'
        '[[ "$MAVEN_OPTS" == *"-Dmaven.repo.local="* ]] && echo "PASS CACHE" >>"$(dirname "$0")/../calls"',
    )
    _bins(tmp_path, mvn=checking_mvn)
    assert "PASS CACHE" in _offline(tmp_path, work, "--full", head, MAVEN_OPTS="")


def test_jvm_flags_in_maven_opts_still_use_the_pass_cache(tmp_path: Path) -> None:
    """MAVEN_OPTS carrying only JVM flags is not a repository override: the
    pass-local repository must still be appended."""
    work = tmp_path / "jvm-opts-work"
    work.mkdir()
    _git(work, "init", "-q", "-b", "main")
    (work / "pom.xml").write_text(_POM.replace("__ARTIFACT__", "root"))
    (work / "A.java").write_text("class A {}\n")
    _git(work, "add", "-A")
    _git(work, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "init")
    head = _git(work, "rev-parse", "HEAD")
    checking_mvn = _FAKE_MVN.replace(
        'echo "mvn $*" >>"$(dirname "$0")/../calls"',
        'echo "mvn $*" >>"$(dirname "$0")/../calls"\n'
        '[[ "$MAVEN_OPTS" == *"-Dmaven.repo.local="* ]] && echo "PASS CACHE" >>"$(dirname "$0")/../calls"\n'
        '[[ "$MAVEN_OPTS" == *"-Xmx2g"* ]] && echo "JVM FLAG KEPT" >>"$(dirname "$0")/../calls"',
    )
    _bins(tmp_path, mvn=checking_mvn)
    text = _offline(tmp_path, work, "--full", head, MAVEN_OPTS="-Xmx2g")
    assert "PASS CACHE" in text and "JVM FLAG KEPT" in text


def test_the_sandbox_requirement_reaches_the_build_job(tmp_path: Path) -> None:
    """An operator's LOOM_CODE_SANDBOX_REQUIRED reaches jvm_build.py, which runs in
    the harness's environment and refuses the build when no sandbox can run here."""
    work = tmp_path / "sandbox-work"
    work.mkdir()
    _git(work, "init", "-q", "-b", "main")
    (work / "pom.xml").write_text(_POM.replace("__ARTIFACT__", "root"))
    (work / "A.java").write_text("class A {}\n")
    _git(work, "add", "-A")
    _git(work, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "init")
    head = _git(work, "rev-parse", "HEAD")
    done = _harness(
        _bins(tmp_path),
        str(work),
        "http://loom",
        "org",
        "code-x",
        LOOM_CODE_SANDBOX_REQUIRED="true",
        FAKE_IDENT=_ident("", head, ""),
        LOOM_API_KEY="k",
    )
    assert done.returncode != 0
    assert "sandbox" in done.stderr.lower()


def _delta_out_build(tmp_path: Path):
    work = tmp_path / "w"
    work.mkdir()
    _git(work, "init", "-q", "-b", "main")
    (work / "pom.xml").write_text(_POM.replace("__ARTIFACT__", "root"))
    (work / "A.java").write_text("class A {}\n")
    _git(work, "add", "-A")
    _git(work, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "init")
    head = _git(work, "rev-parse", "HEAD")
    _bins(tmp_path)
    return _offline(tmp_path, work, "--full", head)


def test_a_standalone_offline_run_still_sandboxes_its_build(tmp_path: Path) -> None:
    """DELTA_OUT is offline output: no worker of this deployment runs the harness
    inside a repository job, so every build goes through jvm_build.py."""
    assert "JVM BUILD JOB" in _delta_out_build(tmp_path)


def test_a_sandbox_requirement_from_a_settings_file_reaches_the_build_job(tmp_path: Path) -> None:
    """An operator can require the sandbox through LOOM_SETTINGS_FILE rather
    than an exported variable. Clearing the environment must not silently
    drop that requirement and start a plain child."""
    settings_file = tmp_path / "loom.yaml"
    settings_file.write_text("version: 1\nsettings:\n  code_sandbox_required: true\n")
    work = tmp_path / "file-config-work"
    work.mkdir()
    _git(work, "init", "-q", "-b", "main")
    (work / "pom.xml").write_text(_POM.replace("__ARTIFACT__", "root"))
    (work / "A.java").write_text("class A {}\n")
    _git(work, "add", "-A")
    _git(work, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "init")
    head = _git(work, "rev-parse", "HEAD")
    done = _harness(
        _bins(tmp_path),
        str(work),
        "http://loom",
        "org",
        "code-x",
        unset=("LOOM_CODE_SANDBOX_REQUIRED",),
        LOOM_SETTINGS_FILE=str(settings_file),
        LOOM_ENV_FILE="",
        FAKE_IDENT=_ident("", head, ""),
        LOOM_API_KEY="k",
    )
    assert done.returncode != 0
    assert "sandbox" in done.stderr.lower()


def test_a_sandbox_requirement_in_the_loom_root_env_file_holds_from_any_directory(
    tmp_path: Path,
) -> None:
    """The deployment's settings are the Loom root's: the identity read loads its
    `.env` by running there, and so does the build helper. A harness started from
    another directory still refuses to build without the sandbox that `.env`
    requires."""
    root = tmp_path / "loom"
    (root / "scripts").mkdir(parents=True)
    (root / "scripts" / "scip_harness").symlink_to(_SCRIPT.parent)
    (root / ".env").write_text("LOOM_CODE_SANDBOX_REQUIRED=true\n")
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    work = _payload_work(tmp_path, "root-env-work", {"A.java": "class A {}\n"})
    head = _git(work, "rev-parse", "HEAD")
    done = _harness(
        _bins(tmp_path),
        str(work),
        "--full",
        head,
        script=root / "scripts" / "scip_harness" / _SCRIPT.name,
        cwd=elsewhere,
        unset=("LOOM_ENV_FILE", "LOOM_SETTINGS_FILE", "LOOM_CODE_SANDBOX_REQUIRED"),
        DELTA_OUT=str(tmp_path / "delta.json"),
    )
    assert done.returncode != 0
    assert "LOOM_CODE_SANDBOX_REQUIRED is set" in done.stderr
    calls = (tmp_path / "calls").read_text()
    assert f"JVM BUILD JOB in {root}" in calls
    assert "mvn -B" not in calls and "scip-java index" not in calls


def test_a_build_can_write_none_of_the_pass_s_lists_or_its_index(tmp_path: Path) -> None:
    """A build runs the repository's code: what it may write is the tree, its own
    temp dir and the Maven cache, never the window's lists or the index the
    uploader sends after the builds."""
    calls = _delta_out_build(tmp_path).splitlines()
    (tree,) = {line.removeprefix("JVM BUILD TREE ") for line in calls if "BUILD TREE" in line}
    work = Path(tree).parent
    writable = [
        Path(line.removeprefix("JVM BUILD WRITABLE ")) for line in calls if "WRITABLE" in line
    ]
    assert len(writable) == 2  # the root build's temp dir and the module's
    for path in writable:
        for name in ("changed.txt", "deleted.txt", "index.scip"):
            assert not (work / name).is_relative_to(path), path


def test_a_successful_build_does_not_publish_a_stale_payload(tmp_path: Path) -> None:
    """On a reused checkout, removing the semanticdb plugin leaves its old
    output on disk. A successful build that emits no fresh payload converts
    none of it, and the source's old rows are retired: the pass builds a
    worktree of the commit, which holds no earlier output, and leaves the
    checkout's own output where it is."""
    work = tmp_path / "stale-work"
    work.mkdir()
    _git(work, "init", "-q", "-b", "main")
    (work / "pom.xml").write_text(_POM.replace("__ARTIFACT__", "root"))
    (work / "A.scala").write_text("object A {}\n")
    _git(work, "add", "-A")
    _git(work, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "init")
    head = _git(work, "rev-parse", "HEAD")
    stale = work / "target" / "classes" / "META-INF" / "semanticdb"
    stale.mkdir(parents=True)
    (stale / "A.scala.semanticdb").write_bytes(b"stale payload from the previous pass")
    # a successful root build that emits NO payload of its own
    quiet_mvn = """#!/usr/bin/env bash
echo "mvn $*" >>"$(dirname "$0")/../calls"
"""
    _bins(tmp_path, mvn=quiet_mvn)
    text = _offline(tmp_path, work, "--full", head)
    assert "semanticdb_to_scip.py" not in text  # no payload was found to convert
    assert "deleted A.scala" in text  # its old compiler rows are retired
    assert (stale / "A.scala.semanticdb").read_bytes() == b"stale payload from the previous pass"


def _payload_work(tmp_path: Path, name: str, scala_files: dict[str, str]):
    work = tmp_path / name
    work.mkdir()
    _git(work, "init", "-q", "-b", "main")
    (work / "pom.xml").write_text(_POM.replace("__ARTIFACT__", "parent"))
    for rel, text in scala_files.items():
        path = work / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
    _git(work, "add", "-A")
    _git(work, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "init")
    return work


def test_a_pass_deletes_nothing_in_the_checkout(tmp_path: Path) -> None:
    """A reused checkout holds tracked SemanticDB fixtures under target/ (enough of
    them that a tracked-file listing cut short by a reader that stops at the first
    line would read as "untracked") and an earlier build's output beside them. The
    pass deletes and writes neither: the build runs in a worktree of the commit,
    the tracked fixtures are excluded from the conversion file by file, the earlier
    output is never converted, and the source no fresh payload names is retired."""
    work = _payload_work(tmp_path, "clean-work", {"A.scala": "object A {}\n"})
    fixtures = work / "target" / "classes" / "META-INF" / "semanticdb" / "fixtures"
    fixtures.mkdir(parents=True)
    for n in range(3000):
        (
            fixtures / f"fixture-{n:05d}-with-a-long-name-to-fill-the-pipe.scala.semanticdb"
        ).write_bytes(b"tracked fixture")
    _git(work, "add", "-f", "target")
    _git(work, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "fixtures")
    stale = work / "target" / "classes" / "META-INF" / "semanticdb" / "A.scala.semanticdb"
    stale.write_bytes(b"stale output")
    head = _git(work, "rev-parse", "HEAD")
    _bins(tmp_path, mvn='#!/usr/bin/env bash\necho "mvn $*" >>"$(dirname "$0")/../calls"\n')
    text = _offline(tmp_path, work, "--full", head)
    assert _git(work, "status", "--porcelain", "--untracked-files=no") == ""
    assert len(list(fixtures.iterdir())) == 3000
    assert stale.read_bytes() == b"stale output"
    assert text.count("--exclude ") == 3000  # each tracked fixture, by its path in the tree
    assert "deleted A.scala" in text
    # the worktree is gone with the pass
    assert _git(work, "worktree", "list", "--porcelain").count("worktree ") == 1


def test_a_parent_without_payload_does_not_retire_a_live_childs_scala(tmp_path: Path) -> None:
    work = _payload_work(
        tmp_path,
        "nested-work",
        {"Root.scala": "object Root {}\n", "child/A.scala": "object A {}\n"},
    )
    (work / "child" / "pom.xml").write_text(_POM.replace("__ARTIFACT__", "child"))
    _git(work, "add", "-A")
    _git(work, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "child pom")
    head = _git(work, "rev-parse", "HEAD")
    # The child DOES emit a payload; only the parent has none. The parent
    # must retire Root.scala and leave the live child's sources alone.
    child_mvn = """#!/usr/bin/env bash
echo "mvn $*" >>"$(dirname "$0")/../calls"
mkdir -p child/target/classes/META-INF/semanticdb
: >child/target/classes/META-INF/semanticdb/A.scala.semanticdb
"""
    _bins(tmp_path, mvn=child_mvn)
    text = _offline(tmp_path, work, "--full", head)
    assert "deleted Root.scala" in text
    assert "deleted child/A.scala" not in text


def test_a_failed_settings_resolve_refuses_the_build(tmp_path: Path) -> None:
    """A settings file that cannot be resolved must not silently disable the
    sandbox requirement: no build runs and the pass fails."""
    work = _payload_work(tmp_path, "settings-work", {"A.java": "class A {}\n"})
    head = _git(work, "rev-parse", "HEAD")
    _bins(tmp_path)
    done = _offline_pass(
        tmp_path,
        work,
        "--full",
        head,
        LOOM_SETTINGS_FILE=str(tmp_path / "missing.yaml"),
        LOOM_ENV_FILE="",
    )
    assert done.returncode != 0
    assert "missing.yaml" in done.stderr
    calls = (tmp_path / "calls").read_text()
    assert "JVM BUILD JOB" in calls
    assert "mvn -B" not in calls and "scip-java index" not in calls


def test_partial_payload_coverage_retires_only_the_missing_sources(tmp_path: Path) -> None:
    """A module whose build emits documents for only some of its Scala
    sources must retire the rows of the missing ones, not keep them live."""
    work = _payload_work(
        tmp_path,
        "partial-work",
        {"a/A.scala": "object A {}\n", "a/B.scala": "object B {}\n"},
    )
    head = _git(work, "rev-parse", "HEAD")
    sem = """#!/usr/bin/env bash
echo "mvn $*" >>"$(dirname "$0")/../calls"
mkdir -p target/classes/META-INF/semanticdb/a
: >target/classes/META-INF/semanticdb/a/A.scala.semanticdb
"""
    _bins(tmp_path, mvn=sem)
    text = _offline(tmp_path, work, "--full", head)
    assert "deleted a/B.scala" in text
    assert "deleted a/A.scala" not in text


def test_a_child_module_without_payload_retires_its_own_sources(tmp_path: Path) -> None:
    """A child module is a prefix of its parent: the exclusion must not
    confuse that with nesting. A child whose plugin was removed has no
    payload, so its own stale sources are retired while a surviving sibling
    module is left alone."""
    work = _payload_work(
        tmp_path,
        "child-work",
        {"parent/Root.scala": "object Root {}\n", "parent/child/A.scala": "object A {}\n"},
    )
    (work / "parent" / "pom.xml").write_text(_POM.replace("__ARTIFACT__", "parent"))
    (work / "parent" / "child" / "pom.xml").write_text(_POM.replace("__ARTIFACT__", "child"))
    _git(work, "add", "-A")
    _git(work, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "nested poms")
    head = _git(work, "rev-parse", "HEAD")
    # Only the parent emits a payload (for its own source); the child has none.
    parent_mvn = """#!/usr/bin/env bash
echo "mvn $*" >>"$(dirname "$0")/../calls"
mkdir -p parent/target/classes/META-INF/semanticdb
: >parent/target/classes/META-INF/semanticdb/Root.scala.semanticdb
"""
    _bins(tmp_path, mvn=parent_mvn)
    text = _offline(tmp_path, work, "--full", head)
    assert "deleted parent/child/A.scala" in text  # the payload-less child's stale rows retire
    assert "deleted parent/Root.scala" not in text  # the parent emitted a document


def test_a_tracked_payload_inside_target_is_not_converted(tmp_path: Path) -> None:
    """A tracked fixture that happens to live under target/ must not be
    converted as fresh output: the conversion excludes it by file, and the
    source's old row is retired instead."""
    work = _payload_work(tmp_path, "tracked-target-work", {"A.scala": "object A {}\n"})
    tracked = work / "target" / "classes" / "META-INF" / "semanticdb" / "A.scala.semanticdb"
    tracked.parent.mkdir(parents=True)
    tracked.write_bytes(b"a tracked fixture inside target/")
    _git(work, "add", "-A")
    _git(work, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "tracked payload")
    head = _git(work, "rev-parse", "HEAD")
    # a successful build that emits nothing
    quiet = """#!/usr/bin/env bash
echo "mvn $*" >>"$(dirname "$0")/../calls"
"""
    _bins(tmp_path, mvn=quiet)
    text = _offline(tmp_path, work, "--full", head)
    assert tracked.is_file(), "the tracked fixture was deleted"
    # the tracked file is excluded by file (not the whole directory)
    assert "/tree/target/classes/META-INF/semanticdb/A.scala.semanticdb" in text  # --exclude
    assert "deleted A.scala" in text  # the source's old row is retired


def test_fresh_output_beside_a_tracked_fixture_is_converted(tmp_path: Path) -> None:
    """A directory with a tracked fixture AND fresh output: the fresh payload
    converts, the tracked one is skipped by file, and the fresh source's row
    is not retired."""
    work = _payload_work(
        tmp_path,
        "mixed-work",
        {"A.scala": "object A {}\n", "B.scala": "object B {}\n"},
    )
    tracked = work / "target" / "classes" / "META-INF" / "semanticdb" / "B.scala.semanticdb"
    tracked.parent.mkdir(parents=True)
    tracked.write_bytes(b"a tracked fixture")
    _git(work, "add", "-A")
    _git(work, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "tracked fixture")
    # the build emits only A.scala beside the tracked fixture
    head = _git(work, "rev-parse", "HEAD")
    mvn = """#!/usr/bin/env bash
echo "mvn $*" >>"$(dirname "$0")/../calls"
mkdir -p target/classes/META-INF/semanticdb
: >target/classes/META-INF/semanticdb/A.scala.semanticdb
"""
    _bins(tmp_path, mvn=mvn)
    text = _offline(tmp_path, work, "--full", head)
    assert "semanticdb_to_scip.py" in text  # the fresh payload converts
    assert "--exclude" in text  # the tracked fixture is excluded by file
    assert "deleted A.scala" not in text  # the fresh source keeps its row
    assert "deleted B.scala" in text  # the tracked-only source's old row is retired


# scip-java as Maven runs it: a module's index documents the Java sources of its own
# `src/main/java`, none of a former child's directory or of a path outside it.
_SRC_MAIN_SCIP_JAVA = """#!/usr/bin/env bash
echo "scip-java $*" >>"$(dirname "$0")/../calls"
while [[ $# -gt 0 ]]; do
  if [[ "$1" == "--output" ]]; then
    : >"$2"
    if [[ -d src/main/java ]]; then find src/main/java -name '*.java' -print0 >"$2"; fi
  fi
  shift
done
"""


def test_a_deleted_child_pom_under_a_surviving_parent_retires_the_child_s_sources(
    tmp_path: Path,
) -> None:
    """`a/b/pom.xml` is deleted and `a/pom.xml`, a jar module, survives. `a`'s build
    compiles `a/src/main/java`, not its former child's sources, so the child's source
    is retired rather than left with the rows `b` wrote; `a`'s own source is rebuilt."""
    work = _payload_work(
        tmp_path,
        "child-gone",
        {
            "a/pom.xml": _POM.replace("__ARTIFACT__", "a"),
            "a/src/main/java/P.java": "class P {}\n",
            "a/b/pom.xml": _POM.replace("__ARTIFACT__", "b"),
            "a/b/src/main/java/X.java": "class X {}\n",
        },
    )
    base = _git(work, "rev-parse", "HEAD")
    (work / "a" / "b" / "pom.xml").unlink()
    (work / "a" / "src" / "main" / "java" / "P.java").write_text("class P { int n; }\n")
    head = _commit_all(work, "child pom gone")
    _bins(tmp_path, scip_java=_SRC_MAIN_SCIP_JAVA)
    calls = _offline(tmp_path, work, base, head)
    assert "scip-java index" in calls
    assert "deleted a/b/src/main/java/X.java" in calls
    assert "changed a/src/main/java/P.java" in calls
    assert "deleted a/src/main/java/P.java" not in calls


@pytest.mark.parametrize("run", ["window", "full"])
def test_a_changed_java_source_the_pass_index_lacks_is_retired(tmp_path: Path, run: str) -> None:
    """A Java source of the pass's change list that no module's index documents (a
    pom's compiler excludes, a source directory Maven no longer reads) is retired, in
    a window and in a full run alike; a source the index documents is not."""
    work = _payload_work(
        tmp_path,
        "uncompiled",
        {"src/main/java/A.java": "class A {}\n", "legacy/Old.java": "class Old {}\n"},
    )
    base = _git(work, "rev-parse", "HEAD")
    for name in ("src/main/java/A.java", "legacy/Old.java"):
        (work / name).write_text("class Edited {}\n")
    head = _commit_all(work, "edit both")
    _bins(tmp_path, scip_java=_SRC_MAIN_SCIP_JAVA)
    calls = _offline(tmp_path, work, base if run == "window" else "--full", head)
    assert "changed legacy/Old.java" in calls
    assert "deleted legacy/Old.java" in calls
    assert "changed src/main/java/A.java" in calls
    assert "deleted src/main/java/A.java" not in calls


def test_a_partial_module_selection_retires_nothing_outside_its_modules(tmp_path: Path) -> None:
    """A MODULES run builds part of the tree on purpose: the sources of a module it
    leaves out have no document in its index and are not retired."""
    work = _payload_work(
        tmp_path,
        "partial",
        {
            "a/pom.xml": _POM.replace("__ARTIFACT__", "a"),
            "a/A.java": "class A {}\n",
            "b/pom.xml": _POM.replace("__ARTIFACT__", "b"),
            "b/B.java": "class B {}\n",
        },
    )
    head = _git(work, "rev-parse", "HEAD")
    _bins(tmp_path)
    calls = _offline(tmp_path, work, "--full", head, MODULES="a")
    assert "changed b/B.java" in calls
    assert "deleted b/B.java" not in calls


def test_a_changed_scala_source_beside_java_payloads_only_is_retired(tmp_path: Path) -> None:
    """A mixed module whose pom no longer declares the Scala plugin, while
    semanticdb-javac still writes Java payloads under its target/: the build
    leaves only `*.java.semanticdb` there. A changed Scala source that no
    document covers is retired by the same rule as a Java source; the Java
    source scip-java documents is not."""
    work = _payload_work(
        tmp_path,
        "mixed-module",
        {"src/main/java/A.java": "class A {}\n", "src/main/scala/S.scala": "object S {}\n"},
    )
    base = _git(work, "rev-parse", "HEAD")
    (work / "src" / "main" / "scala" / "S.scala").write_text("object S { val n = 1 }\n")
    head = _commit_all(work, "edit S")
    java_payloads_mvn = """#!/usr/bin/env bash
echo "mvn $*" >>"$(dirname "$0")/../calls"
mkdir -p target/classes/META-INF/semanticdb/src/main/java
: >target/classes/META-INF/semanticdb/src/main/java/A.java.semanticdb
"""
    _bins(tmp_path, mvn=java_payloads_mvn, scip_java=_SRC_MAIN_SCIP_JAVA)
    calls = _offline(tmp_path, work, base, head)
    assert "--semanticdb-dir ./target/classes/META-INF/semanticdb" in calls
    assert "changed src/main/scala/S.scala" in calls
    assert "deleted src/main/scala/S.scala" in calls
    assert "deleted src/main/java/A.java" not in calls


@pytest.mark.parametrize(
    ("deleted_poms", "survivor", "retired"),
    [
        # `a/y` sits under the first deleted pom; `x` sorts after it
        (("a/pom.xml", "x/pom.xml"), "a/y", ("a/src/main/java/A.java", "x/src/main/java/X.java")),
        # the root pom and one that sorts after it
        (("pom.xml", "web/pom.xml"), "core", ("web/src/main/java/W.java",)),
    ],
)
def test_two_deleted_poms_leave_a_surviving_module_s_unchanged_source_live(
    tmp_path: Path, deleted_poms: tuple[str, ...], survivor: str, retired: tuple[str, ...]
) -> None:
    """Whichever deleted pom the window lists last, a module that still has its
    pom keeps its unchanged source: it is rebuilt, not retired. The sources no
    surviving module claims are retired, on the deletion pass and again by a
    later window that changes them, which succeeds as the deletion pass did."""
    files = {
        f"{survivor}/pom.xml": _POM.replace("__ARTIFACT__", "survivor"),
        f"{survivor}/src/main/java/B.java": "class B {}\n",
    }
    for pom in deleted_poms:
        if pom != "pom.xml":
            files[pom] = _POM.replace("__ARTIFACT__", pom.split("/")[0])
    files.update({path: "class R {}\n" for path in retired})
    work = _payload_work(tmp_path, "two-poms-gone", files)
    base = _git(work, "rev-parse", "HEAD")
    for pom in deleted_poms:
        (work / pom).unlink()
    head = _commit_all(work, "two poms gone")
    _bins(tmp_path, scip_java=_SRC_MAIN_SCIP_JAVA)
    calls = _offline(tmp_path, work, base, head)
    assert f"changed {survivor}/src/main/java/B.java" in calls
    assert f"deleted {survivor}/src/main/java/B.java" not in calls
    for path in retired:
        assert f"deleted {path}" in calls
    for path in (f"{survivor}/src/main/java/B.java", *retired):
        (work / path).write_text("class Edited {}\n")
    later = _commit_all(work, "edit every source")
    (tmp_path / "calls").unlink()
    calls = _offline(tmp_path, work, head, later)
    assert f"deleted {survivor}/src/main/java/B.java" not in calls
    for path in retired:
        assert f"deleted {path}" in calls


# scip-java at a pom-packaged module (a reactor's root): the build runs and writes
# no index.
_NO_INDEX_AT_AN_AGGREGATOR = _SRC_MAIN_SCIP_JAVA.replace(
    'echo "scip-java $*" >>"$(dirname "$0")/../calls"\n',
    'echo "scip-java $*" >>"$(dirname "$0")/../calls"\n'
    "grep -q '<packaging>pom</packaging>' pom.xml && exit 0\n",
)


@pytest.mark.parametrize("later_pass", ["window", "full"])
def test_a_source_a_deleted_pom_leaves_under_a_reactor_root_is_retired_on_every_pass(
    tmp_path: Path, later_pass: str
) -> None:
    """`mod/pom.xml` is deleted under a reactor root that survives. The root is pom
    packaging, so Maven compiles nothing there and claims none of the tree's
    sources: no build runs scip-java at it, which would write no index and fail the
    pass. `mod`'s source, which no module builds now, is retired by the deletion
    pass and by every later pass, a window or a full run; `core`'s keeps its
    document."""
    aggregator = _POM.replace("__ARTIFACT__", "reactor").replace(
        "</version>\n", "</version>\n  <packaging>pom</packaging>\n"
    )
    work = _payload_work(
        tmp_path,
        "reactor",
        {
            "pom.xml": aggregator,
            "core/pom.xml": _POM.replace("__ARTIFACT__", "core"),
            "core/src/main/java/C.java": "class C {}\n",
            "mod/pom.xml": _POM.replace("__ARTIFACT__", "mod"),
            "mod/src/main/java/A.java": "class A {}\n",
        },
    )
    base = _git(work, "rev-parse", "HEAD")
    (work / "mod" / "pom.xml").unlink()
    head = _commit_all(work, "mod pom gone")
    _bins(tmp_path, scip_java=_NO_INDEX_AT_AN_AGGREGATOR)
    calls = _offline(tmp_path, work, base, head)
    assert calls.count("scip-java index") == 1  # core's build, none at the root
    assert "deleted mod/src/main/java/A.java" in calls
    assert "deleted core/src/main/java/C.java" not in calls
    for path in ("mod/src/main/java/A.java", "core/src/main/java/C.java"):
        (work / path).write_text("class Edited {}\n")
    later = _commit_all(work, "edit both")
    (tmp_path / "calls").unlink()
    calls = _offline(tmp_path, work, head if later_pass == "window" else "--full", later)
    assert calls.count("scip-java index") == 1
    assert "deleted mod/src/main/java/A.java" in calls
    assert "deleted core/src/main/java/C.java" not in calls


def test_scip_java_s_own_payloads_stay_out_of_the_payload_scan(tmp_path: Path) -> None:
    """scip-java writes its Java SemanticDB payloads to `--targetroot`, by default
    the module's `target/semanticdb-targetroot`. The pass sends them to the build's
    own writable directory, outside the tree, so no conversion reads them."""
    work = _payload_work(tmp_path, "targetroot", {"src/main/java/A.java": "class A {}\n"})
    head = _git(work, "rev-parse", "HEAD")
    targetroot_java = """#!/usr/bin/env bash
echo "scip-java $*" >>"$(dirname "$0")/../calls"
root=target/semanticdb-targetroot
while [[ $# -gt 0 ]]; do
  [[ "$1" == "--targetroot" ]] && root=$2
  [[ "$1" == "--output" ]] && find src/main/java -name '*.java' -print0 >"$2"
  shift
done
echo "TARGETROOT $root" >>"$(dirname "$0")/../calls"
mkdir -p "$root/META-INF/semanticdb/src/main/java"
: >"$root/META-INF/semanticdb/src/main/java/A.java.semanticdb"
"""
    quiet_mvn = '#!/usr/bin/env bash\necho "mvn $*" >>"$(dirname "$0")/../calls"\n'
    _bins(tmp_path, mvn=quiet_mvn, scip_java=targetroot_java)
    calls = _offline(tmp_path, work, "--full", head)
    assert "--semanticdb-dir" not in calls
    targetroot = calls.split("TARGETROOT ", 1)[1].splitlines()[0]
    writable = [
        line.split(" ", 3)[3] for line in calls.splitlines() if "JVM BUILD WRITABLE" in line
    ]
    tree = calls.split("JVM BUILD TREE ", 1)[1].splitlines()[0]
    assert not targetroot.startswith(tree + "/")
    assert any(targetroot.startswith(w + "/") for w in writable)
    assert "deleted src/main/java/A.java" not in calls


def test_a_changed_parent_pom_beside_its_child_re_emits_the_child_s_sources(
    tmp_path: Path,
) -> None:
    """`app/pom.xml` names `parent/pom.xml` by `<relativePath>`, so a change to the
    parent (the Scala plugin removed) reaches `app`'s unchanged sources from outside
    its directory. Every tracked source joins the change list: the Scala source no
    build documents any more is retired, and the Java source scip-java documents is
    re-emitted."""
    work = _payload_work(
        tmp_path,
        "sibling-parent",
        {
            "parent/pom.xml": _POM.replace("__ARTIFACT__", "parent"),
            "app/pom.xml": _POM.replace("__ARTIFACT__", "app"),
            "app/src/main/java/A.java": "class A {}\n",
            "app/src/main/scala/S.scala": "object S {}\n",
        },
    )
    base = _git(work, "rev-parse", "HEAD")
    (work / "parent" / "pom.xml").write_text(
        _POM.replace("__ARTIFACT__", "parent").replace("0.1.0", "0.2.0")
    )
    head = _commit_all(work, "parent pom drops the plugin")
    quiet_mvn = '#!/usr/bin/env bash\necho "mvn $*" >>"$(dirname "$0")/../calls"\n'
    _bins(tmp_path, mvn=quiet_mvn, scip_java=_SRC_MAIN_SCIP_JAVA)
    calls = _offline(tmp_path, work, base, head)
    assert "changed app/src/main/scala/S.scala" in calls
    assert "deleted app/src/main/scala/S.scala" in calls
    assert "changed app/src/main/java/A.java" in calls
    assert "deleted app/src/main/java/A.java" not in calls


# Two private-use characters, U+E000 and U+E001, that en_US.UTF-8 collates equal, so
# `sort -u` in that locale keeps one name of the two.
_SAME_IN_EN_US = ("\ue000", "\ue001")


def test_names_a_locale_collates_equal_both_reach_the_converter(tmp_path: Path) -> None:
    """In en_US.UTF-8 two distinct names can compare equal, and `sort -u` keeps one.
    A pom change puts every tracked source in the change list and the window deletes
    two sources: each list keeps both names of a pair, so every source is re-emitted
    or retired, whatever locale the harness runs in."""
    locale = {"LC_ALL": "en_US.UTF-8"}
    pair = "".join(f"{c}\0" for c in _SAME_IN_EN_US).encode()
    kept = subprocess.run(["sort", "-zu"], input=pair, capture_output=True, env=locale)
    if kept.stdout.count(b"\0") != 1:
        pytest.skip("no installed locale here collates the two names equal")
    work = _payload_work(
        tmp_path,
        "collate-work",
        {f"{stem}{c}.java": "class A {}\n" for stem in ("X", "Y") for c in _SAME_IN_EN_US},
    )
    base = _git(work, "rev-parse", "HEAD")
    (work / "pom.xml").write_text(_POM.replace("__ARTIFACT__", "renamed"))
    for c in _SAME_IN_EN_US:
        (work / f"Y{c}.java").unlink()
    head = _commit_all(work, "pom change, two deletions")
    _bins(tmp_path)
    calls = _offline(tmp_path, work, base, head, **locale)
    for c in _SAME_IN_EN_US:
        assert f"changed X{c}.java" in calls
        assert f"deleted Y{c}.java" in calls


def test_an_upload_builds_only_the_modules_the_entry_keeps(tmp_path: Path) -> None:
    """`vendor/lib` (the built-in denylist) and `src/it/fixture` (an `exclude` glob,
    an IT fixture whose pom Maven cannot resolve) hold sources the apply refuses, and
    their builds fail. The upload skips both with a skip line, builds `app`, and
    uploads its documents: the pass stays green."""
    work = _payload_work(
        tmp_path,
        "keep-work",
        {
            "app/pom.xml": _POM.replace("__ARTIFACT__", "app"),
            "app/src/main/java/A.java": "class A {}\n",
            "vendor/lib/pom.xml": _POM.replace("__ARTIFACT__", "lib"),
            "vendor/lib/src/main/java/V.java": "class V {}\n",
            "src/it/fixture/pom.xml": _POM.replace("__ARTIFACT__", "${artifactId}"),
            "src/it/fixture/src/main/java/F.java": "class F {}\n",
        },
    )
    head = _git(work, "rev-parse", "HEAD")
    refused_fail = _FAKE_SCIP_JAVA.replace(
        "#!/usr/bin/env bash\n",
        '#!/usr/bin/env bash\ncase "$PWD" in */vendor/* | */src/it/*) exit 1 ;; esac\n',
        1,
    )
    r = {"checkout": work, "bin": _bins(tmp_path, scip_java=refused_fail), "calls": "calls"}
    keep = json.dumps({"path_prefixes": [""], "builtin": True, "patterns": ["src/it/**"]})
    done = _script(r, FAKE_IDENT=_ident("", head, "", keep=keep))
    assert done.returncode == 0, done.stderr
    assert "skip vendor/lib (the entry keeps none of its sources)" in done.stdout
    assert "skip src/it/fixture (the entry keeps none of its sources)" in done.stdout
    calls = (tmp_path / "calls").read_text()
    assert calls.count("scip-java index") == 1  # app's build alone
    assert "--prefix app" in calls


def test_an_upload_builds_no_module_outside_the_entry_s_prefixes(tmp_path: Path) -> None:
    """An entry indexing `app/` only: the `tools` module's sources are out of its
    scope, so its failing build never runs."""
    work = _payload_work(
        tmp_path,
        "prefix-work",
        {
            "app/pom.xml": _POM.replace("__ARTIFACT__", "app"),
            "app/src/main/java/A.java": "class A {}\n",
            "tools/pom.xml": _POM.replace("__ARTIFACT__", "tools"),
            "tools/src/main/java/T.java": "class T {}\n",
        },
    )
    head = _git(work, "rev-parse", "HEAD")
    tools_fail = _FAKE_SCIP_JAVA.replace(
        "#!/usr/bin/env bash\n", '#!/usr/bin/env bash\ncase "$PWD" in */tools) exit 1 ;; esac\n', 1
    )
    r = {"checkout": work, "bin": _bins(tmp_path, scip_java=tools_fail), "calls": "calls"}
    done = _script(r, FAKE_IDENT=_ident("", head, "", keep=json.dumps({"path_prefixes": ["app/"]})))
    assert done.returncode == 0, done.stderr
    assert "skip tools (the entry keeps none of its sources)" in done.stdout
    assert (tmp_path / "calls").read_text().count("scip-java index") == 1


# ---- job mode: the in-server worker's, inside one repository job ------------------------

# What a job-mode build sees, one line a stub run.
_RECORDING_SCIP_JAVA = _FAKE_SCIP_JAVA.replace(
    'echo "scip-java $*" >>"$(dirname "$0")/../calls"',
    'echo "scip-java $*" >>"$(dirname "$0")/../calls"\n'
    'echo "scip-java in $PWD" >>"$(dirname "$0")/../calls"\n'
    'echo "SCIP_JAVA_OPTS=$SCIP_JAVA_OPTS" >>"$(dirname "$0")/../calls"',
)
_RECORDING_MVN = _FAKE_MVN.replace(
    'echo "mvn $*" >>"$(dirname "$0")/../calls"',
    'echo "mvn $*" >>"$(dirname "$0")/../calls"\n'
    'echo "MAVEN_OPTS=$MAVEN_OPTS" >>"$(dirname "$0")/../calls"',
)
# The variables a job-mode run takes from its caller and no other: the test's own
# environment must not decide what the build sees.
_JOB_UNSET = ("DELTA_OUT", "MAVEN_OPTS", "JVM_HEAP_MB", "JVM_M2", "JVM_OWN_HOME", "HTTPS_PROXY")


def _job_tree(tmp_path: Path, name: str = "A.java", text: str = "class A {}\n") -> tuple[Path, str]:
    """A one-module Maven tree at a commit, checked out at it."""
    work = tmp_path / "job-checkout"
    work.mkdir()
    _git(work, "init", "-q", "-b", "main")
    (work / "pom.xml").write_text(_POM.replace("__ARTIFACT__", "root"))
    (work / name).write_text(text)
    return work, _commit_all(work, "init")


def _job_pass(
    tmp_path: Path, work: Path, head: str, base: str = "--full", **env: str
) -> subprocess.CompletedProcess[str]:
    env = {
        "JVM_JOB": "1",
        "DELTA_OUT": str(tmp_path / "out" / "delta.json"),
        "HOME": str(tmp_path / "home"),
        **env,
    }
    (tmp_path / "out").mkdir(exist_ok=True)
    return _harness(tmp_path / "bin", str(work), base, head, unset=_JOB_UNSET, **env)


def _calls(tmp_path: Path) -> list[str]:
    return (tmp_path / "calls").read_text().splitlines()


def test_job_mode_needs_delta_out(repos) -> None:
    done = _harness(
        Path(str(repos["bin"])),
        str(repos["checkout"]),
        "http://loom",
        unset=_JOB_UNSET,
        JVM_JOB="1",
        LOOM_API_KEY="k",
    )
    assert done.returncode == 2
    assert "JVM_JOB runs inside a repository job" in done.stderr
    assert not Path(str(repos["calls"])).exists()  # nothing read, fetched or built


def test_job_mode_builds_in_the_checkout(tmp_path: Path) -> None:
    work, head = _job_tree(tmp_path)
    _bins(tmp_path, scip_java=_RECORDING_SCIP_JAVA)
    done = _job_pass(tmp_path, work, head)
    assert done.returncode == 0, done.stderr
    where = [line.removeprefix("scip-java in ") for line in _calls(tmp_path) if " in /" in line]
    assert [Path(w).resolve() for w in where] == [work.resolve()]
    assert _git(work, "worktree", "list", "--porcelain").count("worktree ") == 1


def test_job_mode_refuses_checkout_not_at_head(tmp_path: Path) -> None:
    work, first = _job_tree(tmp_path)
    (work / "B.java").write_text("class B {}\n")
    second = _commit_all(work, "second")
    _git(work, "checkout", "-q", first)
    _bins(tmp_path)
    done = _job_pass(tmp_path, work, second)
    assert done.returncode == 2
    assert f"the checkout is at {first}, not {second}" in done.stderr
    calls = tmp_path / "calls"
    assert not calls.exists() or "scip-java" not in calls.read_text()


def test_job_mode_runs_no_build_job(tmp_path: Path) -> None:
    """Job mode is already the worker's repository job: a nested build job could not
    start there (the job's seccomp filter refuses a new user namespace)."""
    work, head = _job_tree(tmp_path)
    failing_helper = _FAKE_PYTHON.replace(
        'if [[ "$1" == *jvm_build.py ]]; then',
        'if [[ "$1" == *jvm_build.py ]]; then\n'
        '  echo "JVM BUILD JOB" >>"$(dirname "$0")/../calls"; exit 1',
    )
    _bins(tmp_path, python=failing_helper)
    done = _job_pass(tmp_path, work, head)
    assert done.returncode == 0, done.stderr
    calls = (tmp_path / "calls").read_text()
    assert "JVM BUILD JOB" not in calls
    assert "mvn -B -ntp install -DskipTests" in calls and "scip-java index" in calls


@pytest.mark.parametrize(("heap", "want"), [("2048", "2048"), ("", "4096")])
def test_job_mode_jvm_options(tmp_path: Path, heap: str, want: str) -> None:
    work, head = _job_tree(tmp_path)
    _bins(tmp_path, scip_java=_RECORDING_SCIP_JAVA, mvn=_RECORDING_MVN)
    m2 = tmp_path / "entry-m2"
    env = {"JVM_M2": str(m2), "MAVEN_OPTS": "-Xmx64g -Dinherited=1"}
    if heap:
        env["JVM_HEAP_MB"] = heap
    done = _job_pass(tmp_path, work, head, **env)
    assert done.returncode == 0, done.stderr
    calls = _calls(tmp_path)
    maven = [line.removeprefix("MAVEN_OPTS=").split() for line in calls if "MAVEN_OPTS=" in line]
    scip = [
        line.removeprefix("SCIP_JAVA_OPTS=").split() for line in calls if "SCIP_JAVA_OPTS=" in line
    ]
    assert maven and scip
    tmp = [
        o.removeprefix("-Djava.io.tmpdir=") for o in maven[0] if o.startswith("-Djava.io.tmpdir=")
    ]
    assert len(tmp) == 1 and tmp[0].endswith("/jtmp")
    # inside the pass's work directory, beside the delta
    assert Path(tmp[0]).parent.parent == tmp_path / "out"
    home = tmp_path / "home"
    for opts in maven:
        assert opts == [
            f"-Xmx{want}m",
            f"-Djava.io.tmpdir={tmp[0]}",
            f"-Dmaven.repo.local={m2}",
            f"-Dmaven.compiler.maxmem={want}m",
            f"-Duser.home={home}",
        ]
    assert scip == [[f"-Xmx{want}m", f"-Djava.io.tmpdir={tmp[0]}"]]
    assert m2.is_dir()


def test_job_mode_relay_settings(tmp_path: Path) -> None:
    work, head = _job_tree(tmp_path)
    _bins(tmp_path)
    done = _job_pass(tmp_path, work, head, JVM_OWN_HOME="1", HTTPS_PROXY="http://127.0.0.1:3128")
    assert done.returncode == 0, done.stderr
    root = ET.parse(tmp_path / "home" / ".m2" / "settings.xml").getroot()
    proxies = sorted(
        (p.findtext("protocol"), p.findtext("host"), p.findtext("port")) for p in root.iter("proxy")
    )
    assert proxies == [("http", "127.0.0.1", "3128"), ("https", "127.0.0.1", "3128")]


def test_job_mode_writes_delta_version_3(tmp_path: Path) -> None:
    """The real converter on a Scala tree no payload documents: its source retires."""
    work, head = _job_tree(tmp_path, "a.scala", "object A {}\n")
    real_converter = _FAKE_PYTHON.replace(
        'if [[ "$1" == *utf8_paths.py || "$1" == "-c" ]]',
        'if [[ "$1" == *utf8_paths.py || "$1" == *scip_to_delta.py || "$1" == "-c" ]]',
    )
    _bins(
        tmp_path,
        python=real_converter,
        mvn='#!/usr/bin/env bash\necho "mvn $*" >>"$(dirname "$0")/../calls"\n',
    )
    done = _job_pass(tmp_path, work, head)
    assert done.returncode == 0, done.stderr
    delta = json.loads((tmp_path / "out" / "delta.json").read_text())
    assert delta["delta_version"] == 3
    assert delta["commit"] == head
