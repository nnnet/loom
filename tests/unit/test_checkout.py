"""The checkout facts `loom why` reads: the origin in the form the server derives a
repository's id from (never a credential), the path from the checkout's root, the commit
the lines are read at, and whether the file differs from it."""

from __future__ import annotations

from pathlib import Path

import pytest
from loom import _checkout

from server.code.domain.index.remote import repo_tag
from tests.unit.git_repo import git


@pytest.mark.parametrize(
    "url",
    [
        "https://github.com/Acme/API.git",
        "ssh://git@github.com:22/acme/api",
        "git@github.com:acme/api.git",
        "https://github.com:443/acme/api",
        "https://user:s3cret-token@github.com/acme/api.git",
        "github.com/acme/api",
    ],
)
def test_the_canonical_remote_is_the_one_the_server_hashes(url: str) -> None:
    canonical = _checkout.canonical_remote(url)
    assert canonical == "github.com/acme/api" and "s3cret" not in canonical
    assert repo_tag(url) == repo_tag(canonical)


def test_a_reference_with_no_host_has_no_canonical_remote() -> None:
    assert _checkout.canonical_remote("acme/api") == ""


def _repo(tmp_path: Path) -> Path:
    """A checkout with one commit, which its origin's default branch holds."""
    work = tmp_path / "work"
    git(tmp_path, "init", "-b", "main", str(work))
    (work / "src").mkdir()
    (work / "src" / "a.py").write_text("one\ntwo\n")
    git(work, "add", ".")
    git(work, "commit", "-m", "first")
    git(work, "remote", "add", "origin", "https://user:tok@example.com/Acme/Api.git")
    # the remote branch and origin/HEAD, as a clone sets them
    git(work, "update-ref", "refs/remotes/origin/main", "HEAD")
    git(work, "symbolic-ref", "refs/remotes/origin/HEAD", "refs/remotes/origin/main")
    return work


def test_find_reads_the_checkout_and_names_no_credential(tmp_path: Path) -> None:
    work = _repo(tmp_path)
    found = _checkout.find(str(work / "src"))
    assert found is not None
    assert found.remote == "example.com/acme/api" and found.branch == "main"
    assert found.head_sha == git(work, "rev-parse", "HEAD").strip()
    assert Path(found.root).resolve() == work.resolve()
    assert _checkout.find(str(tmp_path)) is None


def test_a_path_is_read_from_the_directory_given(tmp_path: Path) -> None:
    work = _repo(tmp_path)
    found = _checkout.find(str(work))
    assert found is not None
    assert _checkout.relative_path(found, "a.py", cwd=str(work / "src")) == "src/a.py"
    assert _checkout.relative_path(found, str(work / "src" / "gone.py")) == "src/gone.py"
    with pytest.raises(ValueError):
        _checkout.relative_path(found, "../elsewhere.py", cwd=str(work))


def test_the_pushed_commit_is_head_once_pushed_and_the_fork_point_before(tmp_path: Path) -> None:
    work = _repo(tmp_path)
    found = _checkout.find(str(work))
    assert found is not None
    pushed = git(work, "rev-parse", "HEAD").strip()
    assert _checkout.pushed_commit(found) == pushed
    (work / "src" / "a.py").write_text("one\ntwo\nthree\n")
    git(work, "commit", "-am", "local")
    assert _checkout.pushed_commit(found) == pushed


def test_with_no_default_branch_known_the_pushed_commit_is_where_the_upstream_meets_head(
    tmp_path: Path,
) -> None:
    """`git remote add` then `git push -u` leaves no `origin/HEAD`: the branch's upstream
    names the pushed commit."""
    work = _repo(tmp_path)
    git(work, "symbolic-ref", "--delete", "refs/remotes/origin/HEAD")
    git(work, "update-ref", "refs/remotes/origin/feature", "HEAD")
    git(work, "branch", "--set-upstream-to", "origin/feature")
    found = _checkout.find(str(work))
    assert found is not None
    pushed = git(work, "rev-parse", "HEAD").strip()
    (work / "src" / "a.py").write_text("one\ntwo\nthree\n")
    git(work, "commit", "-am", "local")
    assert _checkout.pushed_commit(found) == pushed
    git(work, "branch", "--unset-upstream")
    assert _checkout.pushed_commit(found) == ""


def test_differs_counts_edits_and_local_commits(tmp_path: Path) -> None:
    work = _repo(tmp_path)
    found = _checkout.find(str(work))
    assert found is not None
    pushed = git(work, "rev-parse", "HEAD").strip()
    assert not _checkout.differs(found, "src/a.py", pushed)
    (work / "src" / "a.py").write_text("one\nTWO\n")
    assert _checkout.differs(found, "src/a.py", pushed)
    git(work, "commit", "-am", "local")
    assert _checkout.differs(found, "src/a.py", pushed)
    assert not _checkout.differs(found, "src/a.py", "--output=x")
