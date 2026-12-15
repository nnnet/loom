# ruff: noqa: F811 — the `intel` fixture is imported from test_code_test_gate and named in signatures
"""`at_commit` on code.test_gate and code.tests_for: the head's rows, less the test files an
older commit does not hold, checked on a real bare mirror in one batch."""

from __future__ import annotations

import asyncio
import hashlib
import itertools
import json
import subprocess
from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError as PydanticValidationError

from server.code.api.models_testing import CodeTestGateInput, CodeTestsForInput
from server.code.app import at_commit
from server.code.app.index import bootstrap, gitrepo, mirrors
from server.code.app.symbol.test_links import TEST_MAP_ROWS, Links
from server.core.errors import BackendUnavailableError, ValidationError
from server.settings import settings
from tests.unit import test_code_tests_for as facets
from tests.unit.code_fixtures import repo_config
from tests.unit.test_code_test_gate import (  # noqa: F401 — fixture reuse
    _DIFF,
    _gate,
    _one_line,
    _py_repo,
    _Repo,
    intel,
)

GTEST = "src/tests/gtest_parts.cpp"  # the test a later fix added
MAPPED = "tests/queries/0_stateless/01234_a.sql"  # there at the commit, changed after it
STEADY = "tests/queries/0_stateless/01111_b.sql"  # the same at both
SOURCE = "src/A.cpp"  # the edited source file, changed after the commit
OTHER = "src/B.cpp"  # a source file the same at both


def _git(cwd: Path, *args: str) -> str:
    return subprocess.run(
        ["git", *args], cwd=cwd, check=True, capture_output=True, text=True
    ).stdout.strip()


@pytest.fixture(autouse=True)
def _no_user_git_config(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    empty = tmp_path / "gitconfig"
    empty.write_text("")
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(empty))
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    # a host without the sandbox, which still clones and fetches an operator's entry
    from server.code.app.index import sandbox

    monkeypatch.setattr(sandbox, "_available", False)
    monkeypatch.setattr(settings, "code_sandbox_required", False)
    monkeypatch.setattr(settings, "code_self_service_git_unsandboxed", False)
    monkeypatch.setattr(settings, "code_history_clone_on_read", True)


def _serve(
    monkeypatch: pytest.MonkeyPatch, git_dir: str, gap: str = "", *, head: str, **entry: Any
) -> None:
    """`git_dir` (or the `gap`) as the mirror of the namespace's entry: an operator's with
    a network remote unless `entry` says otherwise. The read must name the indexed
    `head`: that is what fetches it into a mirror that lacks it."""
    cfg = repo_config(**{"git_dir": git_dir, "git_remote": "https://github.com/o/r.git", **entry})

    async def served(c: Any, *, op: str = "", head: str = "") -> tuple[str, str]:
        assert c is cfg and head == want, head
        return git_dir, gap

    want = head

    monkeypatch.setattr(mirrors, "history_dir", served)
    monkeypatch.setattr(at_commit, "repo_for_namespace", lambda org, ns: cfg)


@pytest.fixture
def mirror(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> dict[str, str]:
    """A bare mirror whose second commit adds GTEST and edits MAPPED and SOURCE, plus a
    side commit the head does not contain, served as the namespace's mirror."""
    wt = tmp_path / "w"
    wt.mkdir()
    _git(wt, "init", "-q", "-b", "main")
    _git(wt, "config", "user.email", "t@example.invalid")
    _git(wt, "config", "user.name", "t")
    first = {SOURCE: "f\n", OTHER: "g\n", MAPPED: "SELECT 1;\n", STEADY: "SELECT 2;\n"}
    for path, text in first.items():
        (wt / path).parent.mkdir(parents=True, exist_ok=True)
        (wt / path).write_text(text)
    _git(wt, "add", ".")
    _git(wt, "commit", "-q", "-m", "merge of the reviewed PR")
    old = _git(wt, "rev-parse", "HEAD")
    (wt / GTEST).parent.mkdir(parents=True)
    (wt / GTEST).write_text("TEST(Parts, x) {}\n")
    (wt / MAPPED).write_text("SELECT 1;\nSELECT 3;\n")
    (wt / SOURCE).write_text("f\nh\n")
    _git(wt, "add", ".")
    _git(wt, "commit", "-q", "-m", "a later fix and its test")
    head = _git(wt, "rev-parse", "HEAD")
    _git(wt, "checkout", "-q", "-b", "side", old)
    (wt / "side.txt").write_text("x\n")
    _git(wt, "add", ".")
    _git(wt, "commit", "-q", "-m", "off the branch")
    side = _git(wt, "rev-parse", "HEAD")
    _git(tmp_path, "clone", "-q", "--bare", str(wt), "mirror.git")
    git_dir = str(tmp_path / "mirror.git")
    _serve(monkeypatch, git_dir, head=head)
    return {"git_dir": git_dir, "old": old, "head": head, "side": side}


class _State:
    def __init__(self, head: str) -> None:
        self.head = head

    async def get_state(self, org: str, ns: str, key: str) -> str:
        return self.head if key == "git_head" else ""


# ---- the batch read ---------------------------------------------------------------


async def test_one_batch_names_each_revisions_blobs(mirror) -> None:
    git_dir, old, head = mirror["git_dir"], mirror["old"], mirror["head"]
    # a directory, a missing path and names the batch input cannot carry (a line break,
    # git's relative-path syntax, which a bare mirror refuses outright) hold no blob
    odd = {"two\nlines.sql", f"./{MAPPED}", f"../{MAPPED}", ".", ".."}
    asked = {GTEST, MAPPED, STEADY, "src/tests", "nowhere.sql", *odd}
    ids = await gitrepo.blob_ids_at(git_dir, (old, head), asked)
    assert set(ids[old]) == {MAPPED, STEADY}
    assert set(ids[head]) == {GTEST, MAPPED, STEADY}
    assert (
        ids[old][STEADY] == ids[head][STEADY] == _git(Path(git_dir), "rev-parse", f"{old}:{STEADY}")
    )
    assert ids[old][MAPPED] != ids[head][MAPPED]
    assert await gitrepo.blob_paths_at(git_dir, old, asked) == {MAPPED, STEADY}


async def test_one_batch_names_each_revs_commit_and_a_failed_read_raises(mirror, tmp_path) -> None:
    git_dir, old, head = mirror["git_dir"], mirror["old"], mirror["head"]
    got = await gitrepo.commit_ids(git_dir, (old[:10], head, "main", "d" * 40))
    # an unknown rev is absent, never an error
    assert got == ({old[:10]: old, head: head, "main": head}, set())
    # a clone git cannot read is not a clone that lacks the rev
    with pytest.raises(gitrepo.GitError):
        await gitrepo.commit_ids(str(tmp_path / "absent.git"), (old,))


@pytest.fixture
def colliding(tmp_path: Path) -> tuple[str, str, str]:
    """(a clone of 1,499 commits on `main`, its tip, a commit whose first four characters
    another commit shares)."""
    wt = tmp_path / "c"
    wt.mkdir()
    _git(wt, "init", "-q", "-b", "main")
    stamp = b"committer t <t@example.invalid> 1700000000 +0000\n"
    stream = b"".join(
        b"commit refs/heads/main\n" + stamp + b"data %d\n%s\n" % (len(m), m)
        for m in (f"c{i}".encode() for i in range(1, 1500))
    )
    subprocess.run(["git", "fast-import", "--quiet"], cwd=wt, input=stream, check=True)
    shas = _git(wt, "rev-list", "main").split()
    first: dict[str, str] = {}
    one = next(first[s[:4]] for s in shas if first.setdefault(s[:4], s) != s)
    return str(wt / ".git"), shas[0], one


async def test_an_abbreviation_that_names_two_commits_is_refused_as_ambiguous(
    colliding, monkeypatch
) -> None:
    """Two commits share their first four characters: git peels that prefix to
    "missing", the bare name says "ambiguous", and the read asks for more characters
    rather than call a commit the head contains one it does not."""
    git_dir, head, one = colliding
    named, ambiguous = await gitrepo.commit_ids(git_dir, (one[:4], one[:12]))
    assert named == {one[:12]: one} and ambiguous == {one[:4]}
    _serve(monkeypatch, git_dir, head=head)
    with pytest.raises(ValidationError, match="is ambiguous on the mirror; give more"):
        await at_commit.resolve(_State(head), "o", "n", one[:4], op="code.test_gate")
    got = await at_commit.resolve(_State(head), "o", "n", one[:12], op="code.test_gate")
    assert got is not None and got.sha == one


@pytest.fixture
def blob_prefix(colliding) -> tuple[str, str, str]:
    """(`colliding`'s clone, its tip, a prefix two loose blobs share and no other object
    does, so it names no commit)."""
    git_dir, head, _ = colliding
    listed = _git(Path(git_dir), "cat-file", "--batch-all-objects", "--batch-check=%(objectname)")
    taken = {oid[:4] for oid in listed.split()}
    first: dict[str, bytes] = {}
    for i in itertools.count():
        body = b"blob %d\n" % i
        prefix = hashlib.sha1(b"blob %d\0" % len(body) + body).hexdigest()[:4]
        if prefix in taken:
            continue
        if prefix in first:
            break
        first[prefix] = body
    for blob in (first[prefix], body):
        oid = subprocess.run(
            ["git", f"--git-dir={git_dir}", "hash-object", "-w", "--stdin"],
            input=blob,
            check=True,
            capture_output=True,
        ).stdout.decode()
        assert oid.startswith(prefix)
    return git_dir, head, prefix


async def test_an_abbreviation_of_several_objects_and_no_commit_is_refused_as_ambiguous(
    blob_prefix, monkeypatch
) -> None:
    """Two blobs share the prefix and no commit does: nothing peels to a commit and the
    bare name says "ambiguous", so the read asks for more characters."""
    git_dir, head, prefix = blob_prefix
    assert await gitrepo.commit_ids(git_dir, (prefix,)) == ({}, {prefix})
    _serve(monkeypatch, git_dir, head=head)
    with pytest.raises(ValidationError, match="is ambiguous on the mirror; give more"):
        await at_commit.resolve(_State(head), "o", "n", prefix, op="code.tests_for")


async def test_a_branch_named_like_hex_is_not_the_commit_the_hex_abbreviates(mirror) -> None:
    """git reads a ref name before an abbreviation, so on a mirror with a branch `beef` at
    the merge, `beef` names the merge though its sha does not start with it: refused with
    a message that says so and asks for the full sha, never answered as of the branch's
    commit."""
    git_dir, old, head = mirror["git_dir"], mirror["old"], mirror["head"]
    name = next(h for h in ("beef", "cafe") if not old.startswith(h))
    _git(Path(git_dir), "update-ref", f"refs/heads/{name}", old)
    assert (await gitrepo.commit_ids(git_dir, (name,)))[0] == {name: old}
    with pytest.raises(ValidationError) as e:
        await at_commit.resolve(_State(head), "o", "n", name, op="code.test_gate")
    assert str(e.value) == (
        f"code.test_gate: at_commit {name} names a branch or tag on the mirror; give the full sha"
    )
    # the merge's own abbreviation, in either case, still resolves to it
    got = await at_commit.resolve(_State(head), "o", "n", old[:8].upper(), op="code.test_gate")
    assert got is not None and got.sha == old


@pytest.mark.parametrize("reader", ["blob_ids_at", "commit_ids"])
async def test_a_batch_the_mirror_answers_short_is_a_retry(mirror, monkeypatch, reader) -> None:
    """A `cat-file --batch-check` that answers one name fewer than it was sent failed:
    neither a file nor a commit the mirror lacks, but a retry."""
    real = gitrepo._git

    async def short(git_dir: str, *args: str, **kw: Any) -> str:
        out = await real(git_dir, *args, **kw)
        batch = any(a.startswith("--batch-check") for a in args)
        return out.split("\n", 1)[-1] if batch else out

    monkeypatch.setattr(gitrepo, "_git", short)
    head = mirror["head"]

    async def read(sha: str) -> Any:
        if reader == "commit_ids":
            return await at_commit.resolve(_State(head), "o", "n", sha, op="code.test_gate")
        at = at_commit.AtCommit(sha, head, mirror["git_dir"])
        return await at_commit.files_at(at, [MAPPED], op="code.test_gate")

    why = "git did not answer" if reader == "commit_ids" else "did not read the files"
    with pytest.raises(BackendUnavailableError, match=why) as e:
        await read(mirror["old"])
    assert e.value.extra["retry_after_s"] == 30
    # at the head's full sha nothing is read, so nothing can fail
    await read(head)


# ---- resolving the commit -----------------------------------------------------------

_HISTORY_DIR = mirrors.history_dir  # before a fixture serves a mirror in its place


@pytest.mark.parametrize(
    ("model", "ask"),
    [
        (CodeTestGateInput, {"files": [SOURCE]}),
        (CodeTestsForInput, {"facets": [{"kind": "setting", "name": "x"}]}),
    ],
)
def test_at_commit_is_empty_or_four_to_forty_hex_chars(model, ask) -> None:
    """git reads no shorter abbreviation: three characters are refused before any
    mirror read, not after a clone the read waits for."""
    for ok in ("", "abcd", "ABC1234", "f" * 40):
        assert model(org="o", namespace="n", at_commit=ok, **ask).at_commit == ok
    for bad in ("a", "abc", "abcg", "f" * 41):
        with pytest.raises(PydanticValidationError):
            model(org="o", namespace="n", at_commit=bad, **ask)


async def test_a_mirror_without_the_indexed_head_starts_its_fetch(
    mirror, monkeypatch, tmp_path
) -> None:
    """Through the real mirror lookup: the read names the indexed head, so a present
    mirror that lacks it starts fetching it, and the 503 clears once the fetch lands."""
    started: list[tuple[str, Any]] = []

    async def job(name: str, run: Any, cfg: Any, wait_s: float) -> bool:
        started.append((name, cfg))
        return False

    # the fixture's working tree indexed one commit the mirror's clone does not hold
    wt = tmp_path / "w"
    _git(wt, "checkout", "-q", "main")
    (wt / "later.txt").write_text("y\n")
    _git(wt, "add", ".")
    _git(wt, "commit", "-q", "-m", "indexed after the mirror's clone")
    head = _git(wt, "rev-parse", "HEAD")
    cfg = repo_config(git_dir=mirror["git_dir"], git_remote="https://github.com/o/r.git")
    monkeypatch.setattr(mirrors, "history_dir", _HISTORY_DIR)
    monkeypatch.setattr(at_commit, "repo_for_namespace", lambda org, ns: cfg)
    monkeypatch.setattr(bootstrap, "mirror_job", job)
    with pytest.raises(BackendUnavailableError, match="does not hold the indexed head"):
        await at_commit.resolve(_State(head), "o", "n", mirror["old"], op="code.test_gate")
    assert started == [("fetch", cfg)]
    # the fetch lands: the same read answers, and starts no second fetch
    _git(Path(mirror["git_dir"]), "fetch", "-q", str(wt), "main:main")
    at = await at_commit.resolve(_State(head), "o", "n", mirror["old"], op="code.test_gate")
    assert at == at_commit.AtCommit(mirror["old"], head, mirror["git_dir"])
    assert started == [("fetch", cfg)]


async def test_a_commit_inside_the_head_resolves_and_an_abbreviation_is_expanded(mirror) -> None:
    repo = _State(mirror["head"])
    assert await at_commit.resolve(repo, "o", "n", "", op="code.test_gate") is None
    at = await at_commit.resolve(repo, "o", "n", mirror["old"][:10].upper(), op="code.test_gate")
    assert at == at_commit.AtCommit(mirror["old"], mirror["head"], mirror["git_dir"])
    assert at.past
    at = await at_commit.resolve(repo, "o", "n", mirror["head"], op="code.test_gate")
    assert at is not None and not at.past


@pytest.mark.parametrize("which", ["side", "later", "unknown"])
async def test_a_commit_the_mirror_places_outside_the_head_is_refused(
    mirror, monkeypatch, which
) -> None:
    # off the branch; after the indexed head; not in the mirror at all
    head = mirror["old"] if which == "later" else mirror["head"]
    _serve(monkeypatch, mirror["git_dir"], head=head)
    sha = {"side": mirror["side"], "later": mirror["head"], "unknown": "d" * 40}[which]
    with pytest.raises(ValidationError, match="not a commit the indexed head contains"):
        await at_commit.resolve(_State(head), "o", "n", sha, op="code.tests_for")


@pytest.mark.parametrize(
    "entry, retried",
    [
        ({}, True),
        # nothing to fetch from
        ({"git_remote": ""}, False),
        # an entry added through the API reaches a network remote only in the sandbox
        ({"source": "registry"}, False),
    ],
)
async def test_a_mirror_without_the_indexed_head_is_retried_only_where_a_read_fetches_it(
    mirror, monkeypatch, entry, retried
) -> None:
    """A mirror that has not fetched the indexed head cannot place any commit against it,
    not even an abbreviation of the head: a 503 the caller retries where the read fetches
    the head into it, else a 422 a retry would only repeat."""
    _serve(monkeypatch, mirror["git_dir"], head="e" * 40, **entry)
    for at in (mirror["old"], "e" * 12):
        with pytest.raises(
            BackendUnavailableError if retried else ValidationError,
            match="does not hold the indexed head",
        ) as e:
            await at_commit.resolve(_State("e" * 40), "o", "n", at, op="code.test_gate")
        if retried:
            assert e.value.extra["retry_after_s"] == 30


@pytest.mark.parametrize("fails", ["cat_file", "merge_base"])
async def test_a_git_call_that_fails_is_a_retry_not_a_refusal(mirror, monkeypatch, fails) -> None:
    """A git call that times out says nothing about the commit: never "not a commit the
    indexed head contains" nor "does not hold the indexed head"."""

    async def timed_out(*a: Any, **k: Any) -> Any:
        raise gitrepo.GitError("git timed out after 20.0s")

    monkeypatch.setattr(gitrepo, "commit_ids" if fails == "cat_file" else "is_ancestor", timed_out)
    with pytest.raises(BackendUnavailableError, match="git did not answer") as e:
        await at_commit.resolve(
            _State(mirror["head"]), "o", "n", mirror["old"], op="code.test_gate"
        )
    assert e.value.extra["retry_after_s"] == 30


async def test_a_mirror_still_cloning_asks_for_a_retry_and_none_here_is_refused(
    monkeypatch,
) -> None:
    _serve(monkeypatch, "", "no_git_mirror: cloning o/code-x", head="a" * 40)
    with pytest.raises(BackendUnavailableError, match="no_git_mirror: cloning o/code-x"):
        await at_commit.resolve(_State("a" * 40), "o", "n", "abc1234", op="code.test_gate")
    _serve(
        monkeypatch,
        "",
        "no_git_mirror: o/code-x names no remote to clone",
        head="a" * 40,
        git_remote="",
    )
    with pytest.raises(ValidationError, match="names no remote to clone"):
        await at_commit.resolve(_State("a" * 40), "o", "n", "abc1234", op="code.test_gate")


async def test_a_namespace_with_no_indexed_head_is_refused_before_any_mirror_read(
    monkeypatch,
) -> None:
    async def never(cfg: Any, **kw: Any) -> tuple[str, str]:
        raise AssertionError("a clone started for a namespace with nothing indexed")

    monkeypatch.setattr(mirrors, "history_dir", never)
    monkeypatch.setattr(at_commit, "repo_for_namespace", lambda org, ns: repo_config())
    with pytest.raises(ValidationError, match="no indexed head"):
        await at_commit.resolve(_State(""), "o", "n", "abc1234", op="code.test_gate")


async def test_at_the_indexed_head_reads_no_mirror(monkeypatch) -> None:
    async def never(cfg: Any, **kw: Any) -> tuple[str, str]:
        raise AssertionError("a mirror read for the head itself")

    monkeypatch.setattr(mirrors, "history_dir", never)
    monkeypatch.setattr(at_commit, "repo_for_namespace", lambda org, ns: repo_config())
    head = "ab" * 20
    at = await at_commit.resolve(_State(head), "o", "n", head.upper(), op="code.test_gate")
    assert at == at_commit.AtCommit(head, head, "") and not at.past


@pytest.mark.parametrize("org", ["o", "other"])
async def test_a_namespace_no_entry_indexes_is_refused_and_reads_no_mirror(
    mirror, monkeypatch, org
) -> None:
    """o/code-a is the scalar entry (`LOOM_CODE_*`), on the mirror the fixture built. A
    namespace no entry indexes is refused as having none, in that entry's org or another,
    and reads no mirror: not the scalar entry's either. o/code-a itself reads its mirror
    through the same `history_dir`."""
    from server.code.domain.index import repos

    reads: list[str] = []
    commit_ids = gitrepo.commit_ids

    async def history_dir(cfg: Any, **kw: Any) -> tuple[str, str]:
        reads.append(cfg.namespace)
        return await _HISTORY_DIR(cfg, **kw)

    async def ids(git_dir: str, *a: Any, **kw: Any) -> Any:
        reads.append(git_dir)
        return await commit_ids(git_dir, *a, **kw)

    scalar = repo_config(org="o", namespace="code-a", git_dir=mirror["git_dir"])
    monkeypatch.setattr(repos, "configured_repos", lambda: [scalar])
    monkeypatch.setattr(at_commit, "repo_for_namespace", repos.repo_for_namespace)
    monkeypatch.setattr(settings, "code_org", "o")
    monkeypatch.setattr(settings, "code_namespace", "code-a")
    monkeypatch.setattr(mirrors, "history_dir", history_dir)
    monkeypatch.setattr(gitrepo, "commit_ids", ids)
    with pytest.raises(ValidationError, match=mirrors.NO_ENTRY_MIRROR):
        await at_commit.resolve(
            _State(mirror["head"]), org, "n", mirror["old"], op="code.test_gate"
        )
    assert reads == []
    got = await at_commit.resolve(
        _State(mirror["head"]), "o", "code-a", mirror["old"], op="code.test_gate"
    )
    assert (got.sha, got.git_dir) == (mirror["old"], mirror["git_dir"])
    assert mirror["git_dir"] in reads


# ---- code.test_gate ----------------------------------------------------------------


class _GateRepo(_Repo):
    def __init__(self, head: str) -> None:
        super().__init__()
        self.head = head

    async def get_state(self, org, ns, key):
        return self.head if key == "git_head" else "c" * 40


async def test_the_gate_at_the_merge_leaves_out_the_test_a_later_fix_added(
    intel, mirror, monkeypatch
) -> None:
    traced: list[dict[str, Any]] = []
    monkeypatch.setattr(intel, "schedule_code_trace", lambda **kw: traced.append(kw["args"]))
    repo = _GateRepo(mirror["head"])
    now = await _gate(intel, repo, diff=_DIFF)
    assert [t["test_path"] for t in now.tests] == [GTEST, MAPPED]
    assert now.unlinked == [] and now.at_commit == {}

    out = await _gate(intel, repo, diff=_DIFF, at_commit=mirror["old"][:12].upper())
    # the static_call row's file came after the commit; the map row's file was there
    assert [(t["test_path"], t["why"]) for t in out.tests] == [(MAPPED, "test_map")]
    assert out.tests[0]["changed_since_at"] is True
    # with the chain's test gone, no test is linked to f; the hunk landed on the head's
    # definitions of a file that changed since the commit, and both rows say so
    assert [(u["qualified_name"], u["changed_since_at"]) for u in out.unlinked] == [
        ("DB::A::f", True)
    ]
    assert [t["changed_since_at"] for t in out.touched_symbols] == [True]
    assert out.at_commit == {"sha": mirror["old"], "head": mirror["head"], "dropped": 1}
    assert out.epistemic == "lower_bound" and "head_links" in out.causes
    # the map read held every row: no row past it went unchecked
    assert out.tests_capped is False and "truncated" not in out.causes
    # the walk's radius counts the nodes kept, not the test the commit lacks
    assert out.by_hop_counts == {1: 1} and now.by_hop_counts == {1: 1, 2: 1}
    # the trace row tells the read at the merge from the read at the head, by the commit
    # resolved, not the abbreviation sent
    assert traced == [{}, {"at_commit": mirror["old"]}]


class _MeasuredRepo(_Repo):
    """`_py_repo`'s module, indexed at the mirror's head, where a coverage run measured
    `render` unexecuted."""

    def __init__(self, head: str) -> None:
        super().__init__()
        py = _py_repo()
        self.head, self.symbols, self.callers = head, py.symbols, py.callers
        for s in self.symbols:
            s["parsed_at"] = head
        self.coverage_files = {
            "pkg/w.py": {"commit_sha": head, "lines": "[[14, 20], [44, 50]]", "tests": 2}
        }
        self.coverage_rows = [
            {
                "src_path": "pkg/w.py",
                "test_path": "tests/test_w.py",
                "confidence": 0.9,
                "evidence": json.dumps({"commit": head, "lines": [[44, 50]]}),
            }
        ]

    async def get_state(self, org, ns, key):
        return self.head

    async def file_rows_for_paths(self, org, ns, paths):
        return {p: {"indexed_commit": self.head} for p in paths}


async def test_a_full_test_map_read_the_commit_left_rows_out_of_is_capped(intel, mirror) -> None:
    """250 map rows link the change and the read takes the strongest 200, of which the
    commit holds 2. The 50 past the read were never checked, so `tests` is capped and the
    answer `truncated`, though `limit` cut nothing."""
    repo = _GateRepo(mirror["head"])
    later = [f"tests/queries/0_stateless/9{i:04}_later.sql" for i in range(248)]
    repo.map_rows = [
        {"test_path": p, "src_path": SOURCE, "confidence": 0.8, "method": "include_graph"}
        for p in [MAPPED, STEADY, *later]
    ]
    out = await _gate(intel, repo, diff=_DIFF, at_commit=mirror["old"])
    assert [t["test_path"] for t in out.tests if t["why"] == "test_map"] == [STEADY, MAPPED]
    assert out.tests_total == len(out.tests) and out.tests_capped is True
    assert "truncated" in out.causes and out.at_commit["dropped"] == 199


async def test_a_full_neighbour_read_the_commit_left_rows_out_of_is_capped(intel, mirror) -> None:
    """More file neighbours than the read takes, of which the commit holds one: the ones
    past the read were never checked, so `tests` is capped and the answer `truncated`."""
    repo = _GateRepo(mirror["head"])
    later = [f"tests/queries/0_stateless/9{i:04}_later.sql" for i in range(250)]
    repo.neighbors = [{"path": p, "callees": 1} for p in [STEADY, *later]]
    out = await _gate(intel, repo, diff=_DIFF, at_commit=mirror["old"])
    assert repo.neighbor_limit == settings.code_test_neighbor_rows + 1
    assert [(t["test_path"], t["why"]) for t in out.tests] == [
        (MAPPED, "test_map"),
        (STEADY, "file_neighbor"),
    ]
    assert out.tests_total == len(out.tests) and out.tests_capped is True
    # the later fix's test and every later neighbour read
    assert (
        "truncated" in out.causes and out.at_commit["dropped"] == settings.code_test_neighbor_rows
    )


async def test_untested_is_empty_at_an_older_commit(intel, mirror) -> None:
    """Only a run at the indexed head counts a definition unexecuted, and an older commit
    keeps only the runs it contains: what the head's run measured is no coverage there."""
    repo = _MeasuredRepo(mirror["head"])
    diff = _one_line("pkg/w.py", 30) + "@@ -46 +46 @@\n-old\n+new\n"
    now = await _gate(intel, repo, diff=diff)
    assert [u["qualified_name"] for u in now.untested] == ["pkg.w::Widget::render"]
    assert now.epistemic == "measured"
    out = await _gate(intel, repo, diff=diff, at_commit=mirror["old"])
    assert out.untested == [] and out.untested_total == 0
    assert "no_coverage" in out.causes and out.epistemic == "lower_bound"


async def test_the_test_maps_coverage_rows_count_only_at_the_head(intel, mirror) -> None:
    """A coverage run wrote STEADY into the test map. The head's gate names it from the
    map. At an older commit a run counts only where the commit contains it, and the map's
    rows do not say which run wrote them, so the row is left out."""
    repo = _GateRepo(mirror["head"])
    row = {"test_path": STEADY, "src_path": SOURCE, "confidence": 0.9, "method": "coverage"}
    repo.map_rows.append(row)
    now = await _gate(intel, repo, diff=_DIFF)
    out = await _gate(intel, repo, diff=_DIFF, at_commit=mirror["old"])
    assert ("test_map", STEADY) in {(t["why"], t["test_path"]) for t in now.tests}
    assert STEADY not in {t["test_path"] for t in out.tests}
    # the mined row stays: only the coverage method is a run's
    assert MAPPED in {t["test_path"] for t in out.tests}


async def test_a_source_file_the_same_at_both_carries_no_flag(intel, mirror) -> None:
    repo = _GateRepo(mirror["head"])
    for s in repo.symbols:
        s["path"] = OTHER
    out = await _gate(intel, repo, files=[OTHER], at_commit=mirror["old"])
    assert out.touched_symbols and all("changed_since_at" not in t for t in out.touched_symbols)


async def test_the_callers_own_test_files_are_read_as_sent(intel, mirror) -> None:
    """A test the change adds is not at the commit and still obliges a run: the change is
    the caller's, and neither it nor its count of left-out files is judged at `at_commit`."""
    repo = _GateRepo(mirror["head"])
    out = await _gate(
        intel, repo, files=[SOURCE, "tests/test_new.py", GTEST], at_commit=mirror["old"]
    )
    changed = [t["test_path"] for t in out.tests if t["why"] == "changed_test"]
    assert changed == [GTEST, "tests/test_new.py"]
    assert all("changed_since_at" not in t for t in out.tests if t["why"] == "changed_test")
    # GTEST's call chain stays too, so f is linked through the caller's own test file and
    # only g, which no test calls at any commit, is unlinked
    assert [u["qualified_name"] for u in out.unlinked] == ["DB::A::g"]
    assert out.at_commit["dropped"] == 0


async def test_a_change_of_test_files_only_reads_nothing_of_the_head(intel, mirror) -> None:
    out = await _gate(intel, _GateRepo(mirror["head"]), files=[GTEST], at_commit=mirror["old"])
    assert [(t["test_path"], t["why"]) for t in out.tests] == [(GTEST, "changed_test")]
    assert "head_links" not in out.causes and out.epistemic == "lower_bound"
    assert out.at_commit == {"sha": mirror["old"], "head": mirror["head"], "dropped": 0}


def _map_row(test_path: str, src_path: str = SOURCE) -> dict[str, Any]:
    return {
        "test_path": test_path,
        "src_path": src_path,
        "confidence": 0.8,
        "method": "include_graph",
    }


@pytest.mark.parametrize("full", [False, True], ids=["short_reads", "full_reads"])
@pytest.mark.parametrize("width", [40, 12], ids=["full_sha", "abbreviation"])
async def test_the_gate_at_the_head_is_the_gate_without_at_commit(
    intel, mirror, width, full
) -> None:
    """The head's full sha reads no mirror; an abbreviation of it resolves on the mirror
    to the head, and both answer as the gate does without `at_commit`, a full test-map and
    neighbour read too: at the head `at_commit` leaves nothing out."""
    repo = _GateRepo(mirror["head"])
    if full:
        later = [f"tests/queries/0_stateless/9{i:04}_later.sql" for i in range(250)]
        repo.map_rows = [_map_row(p) for p in later]
        repo.neighbors = [{"path": p, "callees": 1} for p in later]
    now = await _gate(intel, repo, diff=_DIFF)
    out = await _gate(intel, repo, diff=_DIFF, at_commit=mirror["head"][:width])
    assert out.tests == now.tests and out.unlinked == now.unlinked
    assert out.touched_symbols == now.touched_symbols and out.by_hop_counts == now.by_hop_counts
    assert out.causes == now.causes and "head_links" not in out.causes
    assert out.tests_capped == now.tests_capped
    assert out.at_commit == {"sha": mirror["head"], "head": mirror["head"], "dropped": 0}


async def test_a_full_read_the_commit_holds_every_row_of_is_not_capped(
    intel, mirror, monkeypatch
) -> None:
    """Both reads find a row past their cap, and the commit holds every row within it:
    `at_commit` cut nothing short, so neither `tests_capped` nor `truncated`."""
    monkeypatch.setattr(settings, "code_test_neighbor_rows", 2)
    repo = _GateRepo(mirror["head"])
    held = [_map_row((MAPPED, STEADY)[i % 2], f"src/s{i:03}.cpp") for i in range(TEST_MAP_ROWS)]
    repo.map_rows = [*held, _map_row(GTEST)]
    repo.neighbors = [{"path": p, "callees": 1} for p in (STEADY, MAPPED, GTEST)]
    out = await _gate(intel, repo, diff=_DIFF, at_commit=mirror["old"])
    assert repo.neighbor_limit == 3
    assert {t["test_path"] for t in out.tests} == {MAPPED, STEADY}
    assert out.tests_capped is False and "truncated" not in out.causes
    assert out.at_commit["dropped"] == 1  # the later fix's test, off the call chain


@pytest.mark.parametrize("past_cap", [False, True], ids=["exactly_the_cap", "one_past_it"])
@pytest.mark.parametrize("read", ["test_map", "neighbours"])
async def test_a_read_of_exactly_its_cap_the_commit_left_a_row_out_of_is_not_capped(
    intel, mirror, monkeypatch, read, past_cap
) -> None:
    """A read that matches exactly its cap, one row of which the commit lacks, left no row
    unchecked: neither `tests_capped` nor `truncated`. With one row more past the cap,
    that row was never checked, and both are set."""
    monkeypatch.setattr(settings, "code_test_neighbor_rows", 2)
    later = [f"tests/queries/0_stateless/9{i:04}_later.sql" for i in range(1 + past_cap)]
    repo = _GateRepo(mirror["head"])
    if read == "test_map":
        held = [
            _map_row((MAPPED, STEADY)[i % 2], f"src/s{i:03}.cpp") for i in range(TEST_MAP_ROWS - 1)
        ]
        repo.map_rows = [*held, *map(_map_row, later)]
    else:
        repo.neighbors = [{"path": p, "callees": 1} for p in [STEADY, *later]]
    out = await _gate(intel, repo, diff=_DIFF, at_commit=mirror["old"])
    assert repo.neighbor_limit == 3
    assert out.tests_capped is past_cap and ("truncated" in out.causes) is past_cap
    # the later fix's test, off the call chain, and the later row within the cap
    assert out.at_commit["dropped"] == 2


async def test_a_coverage_run_the_commit_does_not_contain_is_left_out(mirror) -> None:
    old, head = mirror["old"], mirror["head"]
    at = at_commit.AtCommit(old, head, mirror["git_dir"])
    links = Links(
        measured={
            "s1": {"executed": True, "commit": old, "body": []},
            "s2": {"executed": True, "commit": head, "body": []},
            "s3": {"executed": False, "commit": head, "body": []},
        },
        coverage=[
            {"test_path": MAPPED, "roots": ["s1", "s2"], "confidence": 0.5},
            {"test_path": STEADY, "roots": ["s2"], "confidence": 0.5},
            {"test_path": GTEST, "roots": ["s1"], "confidence": 0.5},
        ],
        neighbors=[{"path": GTEST, "callees": 2}, {"path": STEADY, "callees": 1}],
        named={GTEST: "src/parts.py"},
    )
    past, test_map, seen = await at_commit.gate_inputs(
        at, links, [{"test_path": GTEST}], [SOURCE, OTHER], op="code.test_gate"
    )
    # only the run at a commit the merge contains measured anything
    assert past.measured == {"s1": links.measured["s1"]}
    assert past.coverage == [{"test_path": MAPPED, "roots": ["s1"], "confidence": 0.5}]
    assert past.neighbors == [{"path": STEADY, "callees": 1}]
    assert past.named == {} and test_map == []
    # the source files are compared, never dropped or counted
    assert seen.dropped == 1 and seen.changed == {MAPPED, SOURCE}


async def test_a_run_whose_ancestry_git_does_not_answer_is_a_retry(mirror, monkeypatch) -> None:
    """A run at a commit the mirror holds is never left out for a git call that failed."""

    async def timed_out(*a: Any, **k: Any) -> Any:
        raise gitrepo.GitError("git merge-base --is-ancestor timed out")

    monkeypatch.setattr(gitrepo, "is_ancestor", timed_out)
    at = at_commit.AtCommit(mirror["old"], mirror["head"], mirror["git_dir"])
    links = Links(measured={"s2": {"executed": True, "commit": mirror["head"], "body": []}})
    with pytest.raises(BackendUnavailableError, match="git did not answer") as e:
        await at_commit.gate_inputs(at, links, [], [SOURCE], op="code.test_gate")
    assert e.value.extra["retry_after_s"] == 30


async def test_one_read_runs_at_most_eight_ancestry_walks_at_once(mirror, monkeypatch) -> None:
    """Forty coverage runs at distinct commits: each is an ancestry walk in its own git
    process, and no more than eight of them run at once."""
    running = peak = 0

    async def walk(git_dir: str, commit: str, tip: str) -> bool:
        nonlocal running, peak
        running += 1
        peak = max(peak, running)
        await asyncio.sleep(0)
        running -= 1
        return True

    monkeypatch.setattr(gitrepo, "is_ancestor", walk)
    at = at_commit.AtCommit(mirror["old"], mirror["head"], mirror["git_dir"])
    runs = {f"s{i}": {"executed": True, "commit": f"{i:040x}", "body": []} for i in range(1, 41)}
    past, _, _ = await at_commit.gate_inputs(
        at, Links(measured=runs), [], [SOURCE], op="code.test_gate"
    )
    assert past.measured == runs and peak == 8


async def test_a_run_at_a_commit_the_mirror_lacks_is_left_out(mirror) -> None:
    """A parsing commit a force push left off the head: the mirror, which holds all of
    the commit's history, does not hold it, so the commit does not contain it."""
    old = mirror["old"]
    at = at_commit.AtCommit(old, mirror["head"], mirror["git_dir"])
    gone = {"executed": True, "commit": "f" * 40, "body": []}
    links = Links(measured={"s1": {"executed": True, "commit": old, "body": []}, "s9": gone})
    past, _, _ = await at_commit.gate_inputs(at, links, [], [SOURCE], op="code.test_gate")
    assert past.measured == {"s1": links.measured["s1"]}


# ---- code.tests_for ----------------------------------------------------------------


class _FacetRepo(facets._Repo):
    def __init__(self, rows: list[dict[str, Any]], total: int, head: str) -> None:
        super().__init__(rows, total)
        self.head = head

    async def get_state(self, org: str, ns: str, key: str) -> str:
        return self.head if key == "git_head" else ""


def _row(path: str) -> dict[str, Any]:
    return {"path": path, "ordinals": [1], "lines": [1], "confidence": 1.0, "same_statement": True}


async def test_tests_for_at_the_merge_reads_wide_and_leaves_out_later_files(
    monkeypatch, mirror
) -> None:
    from server.code.app import coverage as cc

    rows = [_row(GTEST), _row(MAPPED), _row(STEADY)]
    repo = _FacetRepo(rows, total=3, head=mirror["head"])
    facets._patch(monkeypatch, repo)
    traced: list[dict[str, Any]] = []
    monkeypatch.setattr(cc, "schedule_code_trace", lambda **kw: traced.append(kw["args"]))

    class _In(facets._Input):
        at_commit = mirror["old"]

    out = await cc.handle_code_tests_for(_In())
    assert [t["path"] for t in out.tests] == [MAPPED, STEADY]
    assert out.tests[0]["changed_since_at"] is True and "changed_since_at" not in out.tests[1]
    assert out.total == 2 and out.truncated is False
    assert out.at_commit == {"sha": mirror["old"], "head": mirror["head"], "dropped": 1}
    # past the commit the read is the op's widest, cut to `limit` after the check
    assert repo.calls[0][3] == 500

    out = await cc.handle_code_tests_for(facets._Input())
    assert [t["path"] for t in out.tests] == [GTEST, MAPPED] and out.at_commit == {}
    assert repo.calls[1][3] == 2
    # the trace row tells the read at the merge from the read at the head
    assert traced == [{"at_commit": mirror["old"]}, {}]


async def test_tests_for_charges_its_mirror_read_to_the_at_commit_stage(
    monkeypatch, mirror
) -> None:
    """The git time of a read at an older commit is the `at_commit` stage's, not the
    `tests_for.read` span's around it, and `at_dropped` is on that span alone."""
    import contextlib
    from types import SimpleNamespace

    from server.code.app import coverage as cc
    from server.code.app import spans

    now = [1000.0]
    monkeypatch.setattr(spans, "time", SimpleNamespace(perf_counter=lambda: now[0]))
    real_ids = gitrepo.blob_ids_at

    async def slow(*a: Any, **k: Any) -> Any:
        now[0] += 0.05  # git takes 50 ms
        return await real_ids(*a, **k)

    monkeypatch.setattr(gitrepo, "blob_ids_at", slow)
    real_span = cc.code_span
    attrs: dict[str, dict[str, Any]] = {}

    @contextlib.contextmanager
    def named(name: str, **kw: Any) -> Any:
        with real_span(name, **kw):
            yield name

    monkeypatch.setattr(cc, "code_span", named)
    monkeypatch.setattr(cc, "span_attrs", lambda span, **a: attrs.setdefault(span, {}).update(a))
    facets._patch(monkeypatch, _FacetRepo([_row(GTEST), _row(MAPPED)], 2, mirror["head"]))

    class _In(facets._Input):
        at_commit = mirror["old"]

    wall = spans.start_stage_wall()
    out = await cc.handle_code_tests_for(_In())
    assert [t["path"] for t in out.tests] == [MAPPED] and out.at_commit["dropped"] == 1
    assert wall.column()["at_commit"] == 50 and wall.column()["read"] == 0
    assert attrs["tests_for.at_commit"] == {"at_dropped": 1}
    assert attrs["tests_for.read"] == {"results": 1, "total": 1}


async def test_tests_for_at_the_merge_past_500_matches_keeps_total_an_upper_bound(
    monkeypatch, mirror
) -> None:
    """600 tests match and the 500 read hold 498 the commit lacks: those leave `total`,
    the 100 unread stay in it, unchecked."""
    from server.code.app import coverage as cc

    later = [_row(f"tests/queries/0_stateless/9{i:04}_later.sql") for i in range(498)]
    repo = _FacetRepo([_row(MAPPED), _row(STEADY), *later], total=600, head=mirror["head"])
    facets._patch(monkeypatch, repo)

    class _In(facets._Input):
        at_commit = mirror["old"]

    out = await cc.handle_code_tests_for(_In())
    assert [t["path"] for t in out.tests] == [MAPPED, STEADY]
    assert out.total == 102 and out.truncated is True
    assert out.at_commit["dropped"] == 498 and repo.calls[0][3] == 500


async def test_tests_for_at_the_merge_that_leaves_out_every_row_read_is_no_answer(
    monkeypatch, mirror
) -> None:
    """600 tests match and the commit lacks all 500 read: the empty page says nothing of
    the 100 unread, so it is `truncated`, never `no_match`."""
    from server.code.app import coverage as cc

    later = [_row(f"tests/queries/0_stateless/9{i:04}_later.sql") for i in range(500)]
    facets._patch(monkeypatch, _FacetRepo(later, total=600, head=mirror["head"]))

    class _In(facets._Input):
        at_commit = mirror["old"]

    out = await cc.handle_code_tests_for(_In())
    assert out.tests == [] and out.total == 100 and out.truncated is True
    assert out.verdict == "" and out.abstain is False and out.at_commit["dropped"] == 500


@pytest.mark.parametrize("width", [40, 12], ids=["full_sha", "abbreviation"])
async def test_tests_for_at_the_head_is_tests_for_without_at_commit(
    monkeypatch, mirror, width
) -> None:
    from server.code.app import coverage as cc

    repo = _FacetRepo([_row(GTEST), _row(MAPPED), _row(STEADY)], total=3, head=mirror["head"])
    facets._patch(monkeypatch, repo)

    class _In(facets._Input):
        at_commit = mirror["head"][:width]

    out = await cc.handle_code_tests_for(_In())
    now = await cc.handle_code_tests_for(facets._Input())
    assert (out.tests, out.total, out.truncated) == (now.tests, now.total, now.truncated)
    assert out.at_commit == {"sha": mirror["head"], "head": mirror["head"], "dropped": 0}
    assert repo.calls[0][3] == repo.calls[1][3] == 2


class _WideRepo(_FacetRepo):
    """Also the closest read's candidates and the CMake lane's glob rows."""

    def __init__(self, head: str, *, rows=(), sets=(), globs=()) -> None:
        super().__init__(list(rows), len(rows), head)
        self.sets, self.globs = list(sets), list(globs)

    async def facet_sets_sharing(self, org, ns, facets, *, limit=400):
        self.calls.append(("sharing", limit))
        return self.sets[:limit]

    async def live_facets_of_kind(self, org, ns, kind, *, name_like="", limit=5000):
        return self.globs


async def test_tests_for_closest_at_the_head_is_closest_without_at_commit(
    monkeypatch, mirror
) -> None:
    from server.code.app import coverage as cc

    asked = [("setting", "dialect")]
    sets = [{"path": p, "facets": asked} for p in (GTEST, MAPPED, STEADY)]
    repo = _WideRepo(mirror["head"], sets=sets)
    facets._patch(monkeypatch, repo)

    class _Now(facets._Input):
        closest = True

    class _In(_Now):
        at_commit = mirror["head"]

    out = await cc.handle_code_tests_for(_In())
    now = await cc.handle_code_tests_for(_Now())
    run = {"at_commit", "took_ms", "trace_run_id"}
    assert out.model_dump(exclude=run) == now.model_dump(exclude=run) and now.tests
    assert out.at_commit == {"sha": mirror["head"], "head": mirror["head"], "dropped": 0}
    assert repo.calls == [("sharing", 400), ("sharing", 400)]


async def test_tests_for_closest_at_the_merge_reads_one_past_a_limit_above_400(
    monkeypatch, mirror
) -> None:
    from server.code.app import coverage as cc

    asked = [("setting", "dialect")]
    repo = _WideRepo(mirror["head"], sets=[{"path": STEADY, "facets": asked}])
    facets._patch(monkeypatch, repo)

    class _In(facets._Input):
        closest = True
        limit = 450
        at_commit = mirror["old"]

    out = await cc.handle_code_tests_for(_In())
    assert repo.calls == [("sharing", 451)]
    assert [t["path"] for t in out.tests] == [STEADY] and out.truncated is False


async def test_tests_for_at_the_merge_that_matches_nothing_gives_no_verdict(
    monkeypatch, mirror
) -> None:
    """Nothing carries the facets at the head: there that is `no_match`. At an older
    commit the head's facets cannot show that no test the commit held carried them (a
    statement removed after it matches nothing at the head), so `verdict` is empty; a
    kind the namespace's lanes never wrote is still `not_covered`."""
    from server.code.app import coverage as cc

    repo = _FacetRepo([], total=0, head=mirror["head"])
    facets._patch(monkeypatch, repo)

    class _In(facets._Input):
        at_commit = mirror["old"]

    now = await cc.handle_code_tests_for(facets._Input())
    out = await cc.handle_code_tests_for(_In())
    assert now.verdict == "no_match"
    assert out.tests == [] and out.truncated is False
    assert out.verdict == "" and out.abstain is False
    repo.kinds = set()
    out = await cc.handle_code_tests_for(_In())
    assert out.verdict == "not_covered" and out.abstain is True


async def test_tests_for_closest_at_the_merge_scores_only_the_files_it_held(
    monkeypatch, mirror
) -> None:
    from server.code.app import coverage as cc

    asked = [("setting", "dialect")]
    sets = [
        {"path": GTEST, "facets": asked},
        {"path": MAPPED, "facets": asked},
        {"path": STEADY, "facets": [*asked, ("tag", "long")]},
    ]
    repo = _WideRepo(mirror["head"], sets=sets)
    facets._patch(monkeypatch, repo)

    class _In(facets._Input):
        closest = True
        at_commit = mirror["old"]

    out = await cc.handle_code_tests_for(_In())
    assert [t["path"] for t in out.tests] == [MAPPED, STEADY]
    assert out.tests[0]["changed_since_at"] is True and "changed_since_at" not in out.tests[1]
    # one candidate more than the head's width (400, or `limit` when larger), to tell
    # whether more share a facet; `total` counts the candidates the commit held
    assert repo.calls == [("sharing", 401)]
    assert out.total == 2 and out.truncated is False and out.at_commit["dropped"] == 1


async def test_tests_for_closest_at_the_merge_that_leaves_out_every_candidate_is_no_answer(
    monkeypatch, mirror
) -> None:
    """401 tests share a facet. The head reads the 400 that share both asked facets, and
    the commit lacks all of them: the empty page says nothing of the one past the cut, so
    it is `truncated`, never `no_match`."""
    from server.code.app import coverage as cc

    asked = [("setting", "dialect"), ("tag", "long")]
    later = [
        {"path": f"tests/queries/0_stateless/9{i:04}_later.sql", "facets": asked}
        for i in range(400)
    ]
    # first in the read, which keeps no order: the cut is by facets shared, then path
    sets = [{"path": STEADY, "facets": asked[:1]}, *later]
    repo = _WideRepo(mirror["head"], sets=sets)
    facets._patch(monkeypatch, repo)

    class _In(facets._Input):
        facets = [{"kind": k, "name": n} for k, n in asked]
        closest = True
        at_commit = mirror["old"]

    out = await cc.handle_code_tests_for(_In())
    assert repo.calls == [("sharing", 401)]
    assert out.tests == [] and out.total == 0 and out.truncated is True
    assert out.verdict == "" and out.abstain is False and out.at_commit["dropped"] == 400


async def test_tests_for_closest_at_the_merge_after_a_full_read_is_truncated(
    monkeypatch, mirror
) -> None:
    """401 tests share a facet and the commit holds 2 of the 400 the head reads: the 2 fit
    in `limit`, but a candidate past the read can score higher, so the page is
    `truncated`."""
    from server.code.app import coverage as cc

    asked = [("setting", "dialect")]
    later = [
        {"path": f"tests/queries/0_stateless/9{i:04}_later.sql", "facets": asked}
        for i in range(399)
    ]
    sets = [{"path": MAPPED, "facets": asked}, {"path": STEADY, "facets": asked}, *later]
    repo = _WideRepo(mirror["head"], sets=sets)
    facets._patch(monkeypatch, repo)

    class _In(facets._Input):
        closest = True
        at_commit = mirror["old"]

    out = await cc.handle_code_tests_for(_In())
    assert repo.calls == [("sharing", 401)]
    assert [t["path"] for t in out.tests] == [STEADY, MAPPED]  # tied: by path
    assert out.total == 2 and out.truncated is True and out.verdict == ""
    assert out.at_commit["dropped"] == 398


def test_over_http_an_unknown_commit_is_a_422_and_an_unreadable_mirror_a_503(
    monkeypatch, mirror, tmp_path
) -> None:
    """The refusal and the retry reach a client as the transport serves them: a 422 that
    names why, and a 503 whose `Retry-After` is the hint, at most the 60 s the SDKs wait."""
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from server.transport.http import build_router

    facets._patch(monkeypatch, _FacetRepo([_row(MAPPED)], total=1, head=mirror["head"]))
    monkeypatch.setattr(settings, "auth_required", False)
    app = FastAPI()
    app.include_router(build_router())
    client = TestClient(app)
    ask = {"facets": [{"kind": "setting", "name": "dialect"}]}
    r = client.post("/v1/code.tests_for", json={**ask, "at_commit": "d" * 40})
    assert r.status_code == 422, r.text
    assert "is not a commit the indexed head contains" in r.text
    assert r.json()["detail"]["reason"] == "outside_indexed_head"
    _serve(monkeypatch, str(tmp_path / "absent.git"), head=mirror["head"])
    r = client.post("/v1/code.tests_for", json={**ask, "at_commit": mirror["old"]})
    assert r.status_code == 503, r.text
    assert r.headers["Retry-After"] == "30" and "git did not answer" in r.text
    monkeypatch.setattr(settings, "code_bootstrap_mirror_retry_s", 300.0)
    r = client.post("/v1/code.tests_for", json={**ask, "at_commit": mirror["old"]})
    assert r.status_code == 503 and r.headers["Retry-After"] == "60", r.text


def _glob(path: str, ordinal: int = 1) -> dict[str, Any]:
    """A CMake list's glob row covering SOURCE."""
    return {"path": path, "name": "src/*.cpp", "ordinal": ordinal, "line": 3, "confidence": 0.9}


class _Builds(facets._Input):
    facets = [{"kind": "builds", "name": SOURCE}]
    limit = 10


async def test_tests_for_at_the_merge_leaves_out_a_later_glob_row(monkeypatch, mirror) -> None:
    from server.code.app import coverage as cc

    repo = _WideRepo(mirror["head"], rows=[_row(MAPPED)], globs=[_glob(GTEST), _glob(STEADY)])
    facets._patch(monkeypatch, repo)

    class _In(_Builds):
        at_commit = mirror["old"]

    out = await cc.handle_code_tests_for(_In())
    assert [(t["path"], t.get("via", "")) for t in out.tests] == [
        (MAPPED, ""),
        (STEADY, "glob:src/*.cpp"),
    ]
    assert out.tests[0]["changed_since_at"] is True and "changed_since_at" not in out.tests[1]
    assert out.total == 2 and out.at_commit["dropped"] == 1


async def test_tests_for_undercounts_glob_rows_past_limit_at_the_head_and_at_an_older_commit(
    monkeypatch, mirror
) -> None:
    """More glob rows than `limit`: both reads count only `limit` of them, so `total`
    undercounts and the page is not `truncated`, the head's behaviour; the older commit
    counts after it leaves out the list it does not hold."""
    from server.code.app import coverage as cc

    globs = [_glob(GTEST), *(_glob(STEADY, ordinal=i) for i in range(1, 31))]
    repo = _WideRepo(mirror["head"], globs=globs)
    facets._patch(monkeypatch, repo)

    class _In(_Builds):
        at_commit = mirror["old"]

    now = await cc.handle_code_tests_for(_Builds())
    out = await cc.handle_code_tests_for(_In())
    assert (len(now.tests), now.total, now.truncated) == (10, 10, False)
    assert (len(out.tests), out.total, out.truncated) == (10, 10, False)
    assert out.at_commit["dropped"] == 1 and GTEST not in {t["path"] for t in out.tests}
