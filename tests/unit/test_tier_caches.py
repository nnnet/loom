"""tier_caches: a compiler tier's per-entry cache directory is made 0700 and marked with
its tier, an existing one another tier or no tier marked is refused with its mode and
contents as they were (an empty one, which a killed worker leaves, is taken), and no
operation follows a link a job planted: a mode changes through an O_PATH descriptor
(lchmod where os.O_PATH is missing), a removal unlinks a link and opens up a read-only
tree before it removes it again, naming the full path of what it still cannot remove."""

from __future__ import annotations

import errno
import os
import shutil
import stat
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from server.code.app.index import tier_caches
from server.code.app.index.tier_caches import MARKER
from server.code.app.index.tier_health import ToolOutputError
from server.core.paths import REPO_ROOT
from server.settings import settings

CFG = SimpleNamespace(org="o", namespace="ns")

# modes refuse no one running as root
not_root = pytest.mark.skipif(os.geteuid() == 0, reason="root reads any mode")


def _mode(path: Path) -> int:
    return stat.S_IMODE(os.lstat(path).st_mode)


def _open_all(root: Path) -> None:
    """Every real directory under `root` 0700, so tmp_path can be removed."""
    os.chmod(root, 0o700)
    for where, dirs, _files in os.walk(root):
        for name in dirs:
            path = os.path.join(where, name)
            if not os.path.islink(path):
                os.chmod(path, 0o700)


@pytest.fixture(autouse=True)
def _opened(tmp_path: Path):
    yield
    _open_all(tmp_path)


@pytest.fixture
def outside(tmp_path: Path):
    """A directory no operation may change: a file in it that reads like a jvm marker,
    the directory read-only; both checked after the test."""
    found = tmp_path / "outside"
    found.mkdir()
    (found / "file").write_text("tier=jvm\n")
    found.chmod(0o555)
    yield found
    assert _mode(found) == 0o555
    assert sorted(os.listdir(found)) == ["file"]
    assert (found / "file").read_text() == "tier=jvm\n"


def _refused(error: pytest.ExceptionInfo[ToolOutputError], path: Path) -> None:
    assert error.value.kind == "permission"
    assert f"'{path}': permission denied" in str(error.value)
    assert "keeps its cache" in str(error.value)


def test_entry_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    entry = tier_caches.entry_dir("rel/root", CFG)
    assert entry.is_absolute()
    assert entry == tmp_path / "rel" / "root" / "o" / "ns"


def test_ensure_entry_modes_and_marker(tmp_path: Path) -> None:
    old = os.umask(0)
    try:
        root = tmp_path / "missing" / "root"
        entry = tier_caches.ensure_entry(str(root), CFG, "jvm")
        assert entry == root / "o" / "ns"
        assert _mode(root / "o") == 0o700 and _mode(entry) == 0o700
        marker = entry / MARKER
        assert stat.S_ISREG(os.lstat(marker).st_mode) and _mode(marker) == 0o600
        first, second = marker.read_text().splitlines()
        assert first == "tier=jvm" and "o/ns" in second
        # directories that existed open to others are closed
        other = tmp_path / "other"
        (other / "o" / "ns").mkdir(parents=True, mode=0o755)
        (other / "o").chmod(0o755)
        tier_caches.ensure_entry(str(other), CFG, "jvm")
        assert _mode(other / "o") == 0o700 and _mode(other / "o" / "ns") == 0o700
    finally:
        os.umask(old)


def test_ensure_entry_accepts_its_own_entry(tmp_path: Path) -> None:
    entry = tier_caches.ensure_entry(str(tmp_path), CFG, "jvm")
    (entry / "m2").mkdir()
    (entry / "m2" / "artifact.jar").write_text("jar")
    assert tier_caches.ensure_entry(str(tmp_path), CFG, "jvm") == entry
    assert (entry / "m2" / "artifact.jar").read_text() == "jar"
    assert tier_caches.marker_tier(entry) == "jvm"


def test_ensure_entry_refuses_an_unmarked_entry(tmp_path: Path) -> None:
    entry = tmp_path / "o" / "ns"
    entry.mkdir(parents=True)
    entry.chmod(0o755)
    (entry / "file").write_text("theirs")
    with pytest.raises(ToolOutputError) as error:
        tier_caches.ensure_entry(str(tmp_path), CFG, "jvm")
    _refused(error, entry)
    assert (entry / "file").read_text() == "theirs"
    assert _mode(entry) == 0o755  # reset only once the entry is accepted
    assert _mode(tmp_path / "o") == 0o700
    assert not os.path.lexists(entry / MARKER)


def test_ensure_entry_takes_an_empty_unmarked_entry(tmp_path: Path) -> None:
    """A worker killed between os.mkdir and the marker leaves the entry empty."""
    entry = tmp_path / "o" / "ns"
    entry.mkdir(parents=True)
    entry.chmod(0o755)
    assert tier_caches.ensure_entry(str(tmp_path), CFG, "jvm") == entry
    assert tier_caches.marker_tier(entry) == "jvm"
    assert _mode(entry) == 0o700


@not_root
def test_ensure_entry_refuses_an_empty_entry_it_cannot_list(tmp_path: Path) -> None:
    entry = tmp_path / "o" / "ns"
    entry.mkdir(parents=True)
    entry.chmod(0o000)
    with pytest.raises(ToolOutputError) as error:
        tier_caches.ensure_entry(str(tmp_path), CFG, "jvm")
    _refused(error, entry)
    assert _mode(entry) == 0o000
    entry.chmod(0o700)
    assert os.listdir(entry) == []


def test_ensure_entry_refuses_another_tiers_entry(tmp_path: Path) -> None:
    entry = tmp_path / "o" / "ns"
    entry.mkdir(parents=True)
    (entry / MARKER).write_text("tier=go\n")
    with pytest.raises(ToolOutputError) as error:
        tier_caches.ensure_entry(str(tmp_path), CFG, "jvm")
    _refused(error, entry)
    assert (entry / MARKER).read_text() == "tier=go\n"


def test_ensure_entry_refuses_a_link(tmp_path: Path, outside: Path) -> None:
    root = tmp_path / "root"
    root.mkdir()
    (root / "o").symlink_to(outside)
    with pytest.raises(ToolOutputError) as error:
        tier_caches.ensure_entry(str(root), CFG, "jvm")
    assert error.value.kind == "permission"
    assert str(error.value) == (
        f"'{root / 'o'}': permission denied (a link or not a directory where the tier "
        "keeps its cache)"
    )


def test_ensure_entry_refuses_a_planted_marker_link(tmp_path: Path, outside: Path) -> None:
    entry = tmp_path / "o" / "ns"
    entry.mkdir(parents=True)
    (entry / MARKER).symlink_to(outside / "file")
    with pytest.raises(ToolOutputError) as error:
        tier_caches.ensure_entry(str(tmp_path), CFG, "jvm")
    _refused(error, entry)
    assert os.readlink(entry / MARKER) == str(outside / "file")


def test_marker_tier(tmp_path: Path, outside: Path) -> None:
    entry = tmp_path / "entry"
    entry.mkdir()
    marker = entry / MARKER
    marker.write_text("tier=jvm\nanything\n")
    assert tier_caches.marker_tier(entry) == "jvm"
    marker.unlink()
    assert tier_caches.marker_tier(entry) is None
    marker.symlink_to(outside / "file")
    assert tier_caches.marker_tier(entry) is None
    marker.unlink()
    marker.mkdir()
    assert tier_caches.marker_tier(entry) is None
    marker.rmdir()
    marker.write_text("junk\n")
    assert tier_caches.marker_tier(entry) is None


@not_root
def test_marker_tier_reads_none_in_an_unsearchable_entry(tmp_path: Path) -> None:
    entry = tmp_path / "entry"
    entry.mkdir()
    (entry / MARKER).write_text("tier=jvm\n")
    entry.chmod(0o000)
    assert tier_caches.marker_tier(entry) is None


def test_restore_marker_replaces_a_link(tmp_path: Path, outside: Path) -> None:
    entry = tier_caches.ensure_entry(str(tmp_path), CFG, "jvm")
    (entry / MARKER).unlink()
    (entry / MARKER).symlink_to(outside / "file")
    tier_caches.restore_marker(entry, "jvm", CFG)
    assert stat.S_ISREG(os.lstat(entry / MARKER).st_mode)
    assert tier_caches.marker_tier(entry) == "jvm"


def test_restore_marker_replaces_a_directory(tmp_path: Path) -> None:
    entry = tier_caches.ensure_entry(str(tmp_path), CFG, "jvm")
    (entry / MARKER).unlink()
    (entry / MARKER).mkdir()
    (entry / MARKER / "file").write_text("x")
    (entry / MARKER).chmod(0o000)
    tier_caches.restore_marker(entry, "jvm", CFG)
    assert stat.S_ISREG(os.lstat(entry / MARKER).st_mode)
    assert tier_caches.marker_tier(entry) == "jvm"


@not_root
def test_restore_marker_resets_an_unsearchable_entry(tmp_path: Path) -> None:
    """A job without the sandbox takes its entry's search permission away."""
    entry = tier_caches.ensure_entry(str(tmp_path), CFG, "jvm")
    entry.chmod(0o000)
    tier_caches.restore_marker(entry, "jvm", CFG)
    assert _mode(entry) == 0o700
    assert tier_caches.marker_tier(entry) == "jvm"
    assert tier_caches.ensure_entry(str(tmp_path), CFG, "jvm") == entry


def test_empty_entry_keeps_the_marker(tmp_path: Path, outside: Path) -> None:
    entry = tier_caches.ensure_entry(str(tmp_path), CFG, "jvm")
    (entry / "m2").mkdir()
    (entry / "m2" / "x").write_text("x")
    (entry / "work").mkdir()
    (entry / "work" / "f").write_text("f")
    (entry / "work").chmod(0o000)
    (entry / "l").symlink_to(outside)
    tier_caches.empty_entry(entry)
    assert os.listdir(entry) == [MARKER]


def test_remove_tree_unlinks_a_top_level_link(tmp_path: Path, outside: Path) -> None:
    work = tmp_path / "work"
    work.symlink_to(outside)
    tier_caches.remove_tree(work)
    assert not os.path.lexists(work)


def test_remove_tree_does_not_follow_a_link_below(tmp_path: Path, outside: Path) -> None:
    work = tmp_path / "work"
    work.mkdir()
    (work / "m2").symlink_to(outside)
    tier_caches.remove_tree(work)
    assert not os.path.lexists(work)


def test_remove_tree_read_only(tmp_path: Path) -> None:
    work = tmp_path / "work"
    for name, mode in (("ro", 0o555), ("none", 0o000), ("wx", 0o311)):
        (work / name).mkdir(parents=True)
        (work / name / "f").write_text("f")
        (work / name / "f").chmod(0o444)
        (work / name).chmod(mode)
    tier_caches.remove_tree(work)
    assert not os.path.lexists(work)


def test_remove_tree_read_only_with_a_link(tmp_path: Path, outside: Path) -> None:
    work = tmp_path / "work"
    work.mkdir()
    (work / "l").symlink_to(outside)
    work.chmod(0o500)
    tier_caches.remove_tree(work)
    assert not os.path.lexists(work)


@not_root
def test_remove_tree_second_failure_is_permission(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    work = tmp_path / "work"
    (work / "a" / "b").mkdir(parents=True)
    (work / "a" / "b" / "f").write_text("f")
    (work / "a").chmod(0o500)
    calls: list[Any] = []
    real_rmtree = shutil.rmtree

    def counted(*args: Any, **kwargs: Any) -> None:
        calls.append(args)
        real_rmtree(*args, **kwargs)

    monkeypatch.setattr(tier_caches, "_open_up", lambda *_a, **_k: None)
    monkeypatch.setattr(shutil, "rmtree", counted)
    with pytest.raises(ToolOutputError) as error:
        tier_caches.remove_tree(work)
    assert error.value.kind == "permission"
    assert f"'{work / 'a' / 'b'}': permission denied (the tier cannot remove it)" in str(
        error.value
    )
    assert len(calls) == 2


def test_remove_tree_names_the_tree_when_no_entry_is_named(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    work = tmp_path / "work"
    work.mkdir()

    def refuse(*_args: Any, **_kwargs: Any) -> None:
        raise PermissionError(13, "Permission denied", "b")

    monkeypatch.setattr(shutil, "rmtree", refuse)
    with pytest.raises(ToolOutputError) as error:
        tier_caches.remove_tree(work)
    assert error.value.kind == "permission"
    assert str(error.value) == f"'{work}': permission denied (the tier cannot remove it)"


def test_remove_tree_absent(tmp_path: Path) -> None:
    tier_caches.remove_tree(tmp_path / "missing")


def test_fresh_dir_replaces_a_planted_link(tmp_path: Path, outside: Path) -> None:
    work = tmp_path / "work"
    work.symlink_to(outside)
    assert tier_caches.fresh_dir(work) == work
    assert stat.S_ISDIR(os.lstat(work).st_mode) and _mode(work) == 0o700
    assert os.listdir(work) == []


def test_ensure_dir(tmp_path: Path, outside: Path) -> None:
    m2 = tmp_path / "m2"
    m2.symlink_to(outside)
    tier_caches.ensure_dir(m2)
    assert stat.S_ISDIR(os.lstat(m2).st_mode)
    m2.rmdir()
    m2.write_text("planted")
    tier_caches.ensure_dir(m2)
    assert stat.S_ISDIR(os.lstat(m2).st_mode)
    (m2 / "kept").write_text("kept")
    m2.chmod(0o755)
    assert tier_caches.ensure_dir(m2) == m2
    assert (m2 / "kept").read_text() == "kept" and _mode(m2) == 0o700


def test_chmod_dir_opens_mode_0000(tmp_path: Path) -> None:
    d = tmp_path / "d"
    d.mkdir()
    d.chmod(0o000)
    tier_caches._chmod_dir(d, 0o700)
    assert _mode(d) == 0o700


def test_chmod_dir_names_the_directory_it_cannot_change(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Another user's directory: the error names it, not the descriptor's /proc entry."""
    d = tmp_path / "d"
    d.mkdir()

    def refuse(target: Any, *_args: Any, **_kwargs: Any) -> None:
        raise PermissionError(errno.EPERM, os.strerror(errno.EPERM), str(target))

    with monkeypatch.context() as patched, pytest.raises(PermissionError) as error:
        patched.setattr(os, "chmod", refuse)  # undone before the fixtures reopen tmp_path
        tier_caches._chmod_dir(d, 0o700)
    assert error.value.filename == str(d)
    assert error.value.errno == errno.EPERM


def test_chmod_dir_refuses_a_link(tmp_path: Path, outside: Path) -> None:
    link = tmp_path / "link"
    link.symlink_to(outside)
    with pytest.raises(OSError):
        tier_caches._chmod_dir(link, 0o700)


def test_modes_change_without_o_path(
    tmp_path: Path, outside: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Where os.O_PATH is missing (macOS), a mode changes through lchmod once lstat shows
    a directory, and the marker's directory opens for reading after it is set to 0700."""
    monkeypatch.delattr(os, "O_PATH")
    entry = tier_caches.ensure_entry(str(tmp_path / "root"), CFG, "jvm")
    assert _mode(entry.parent) == 0o700 and _mode(entry) == 0o700
    assert tier_caches.marker_tier(entry) == "jvm"
    (entry / MARKER).unlink()
    (entry / MARKER).symlink_to(outside / "file")
    entry.chmod(0o000)
    tier_caches.restore_marker(entry, "jvm", CFG)
    assert _mode(entry) == 0o700
    assert stat.S_ISREG(os.lstat(entry / MARKER).st_mode)
    assert tier_caches.marker_tier(entry) == "jvm"
    link = tmp_path / "link"
    link.symlink_to(outside)
    with pytest.raises(NotADirectoryError):
        tier_caches._chmod_dir(link, 0o700)


def test_make_dirs_writable(tmp_path: Path, outside: Path) -> None:
    root = tmp_path / "checkout"
    (root / "a" / "b" / "c").mkdir(parents=True)
    (root / "a" / "d").mkdir()
    (root / ".git" / "objects").mkdir(parents=True)
    (root / "l").symlink_to(outside)
    (root / ".git" / "objects").chmod(0o555)
    (root / "a" / "b" / "c").chmod(0o000)
    (root / "a" / "b").chmod(0o500)
    (root / "a" / "d").chmod(0o311)
    tier_caches.make_dirs_writable(root)
    for name in ("a/b", "a/b/c", "a/d"):
        assert _mode(root / name) & 0o700 == 0o700, name
    assert _mode(root / ".git" / "objects") == 0o555


def test_unsafe_root(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    home = Path.home()
    repos, checkout = tmp_path / "repos", tmp_path / "checkout"
    env_dir = tmp_path / "env"
    env_dir.mkdir()
    monkeypatch.setattr(settings, "code_repos_root", str(repos))
    monkeypatch.setattr(settings, "code_scip_checkout_dir", str(checkout))
    monkeypatch.setenv("LOOM_ENV_FILE", str(env_dir / ".env"))
    link = tmp_path / "to-home"
    link.symlink_to(home)
    for root in ("/", home, home.parent, REPO_ROOT, repos, checkout, env_dir, link):
        assert tier_caches.unsafe_root(str(root)), root
    fresh = tmp_path / "fresh"
    fresh.mkdir()
    assert tier_caches.unsafe_root(str(fresh)) == ""


def test_unsafe_root_refuses_overlapping_cache_roots(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cache = tmp_path / "c"
    cache.mkdir()
    monkeypatch.setattr(settings, "code_scip_go_modcache", str(cache))
    link = tmp_path / "to-c"
    link.symlink_to(cache)
    for root in (cache / "x", tmp_path, link):
        assert "code_scip_go_modcache" in tier_caches.unsafe_root(str(root)), root
    assert tier_caches.unsafe_root(str(cache), "code_scip_go_modcache") == ""
