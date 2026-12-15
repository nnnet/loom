"""tier_checkout: a compiler tier takes a checkout only when its marker names the tier,
when it was fresh before the pass, or when it sits at one of the exact paths Loom
derives for the entry, compared resolved; any other tree (a developer's clone at an
operator's scip_checkout_dir, also one kept beside the derived paths) is refused with
kind `permission` and left as it was. The tier's move is a forced checkout and
`git clean -ffdxq`, run once more after the tree is made writable, and a second failure
names the absolute path git could not remove."""

from __future__ import annotations

import asyncio
import os
import stat
import subprocess
from pathlib import Path
from typing import Any

import pytest

from server.code.app.index import compiler_tier, tier_caches, tier_checkout
from server.code.app.index.tier_checkout import CHECKOUT_MARKER
from server.code.app.index.tier_health import ToolOutputError
from server.settings import settings
from tests.unit.code_fixtures import repo_config

not_root = pytest.mark.skipif(os.geteuid() == 0, reason="root reads any mode")


def _git(cwd: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-C", str(cwd), *args], check=True, capture_output=True, text=True
    ).stdout.strip()


def _commit(repo: Path, message: str) -> str:
    _git(repo, "add", "-A")
    _git(repo, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", message)
    return _git(repo, "rev-parse", "HEAD")


def _clone(path: Path) -> Path:
    """A developer's clone: a commit, an untracked note and an ignored build output."""
    path.mkdir(parents=True)
    _git(path, "init", "-q", "-b", "main")
    (path / "App.java").write_text("class App {}\n")
    (path / ".gitignore").write_text("build/\n")
    _commit(path, "c1")
    (path / "notes.txt").write_text("my notes\n")
    (path / "build").mkdir()
    (path / "build" / "out.class").write_text("class\n")
    return path


def _state(path: Path) -> dict[str, Any]:
    """What a refusal must leave as it was: every file and mode, HEAD and .git's entries."""
    files = {}
    for where, _dirs, names in os.walk(path):
        for name in (*names, *_dirs):
            p = Path(where, name)
            st = os.lstat(p)
            body = p.read_bytes() if stat.S_ISREG(st.st_mode) else b""
            files[str(p.relative_to(path))] = (stat.S_IMODE(st.st_mode), body)
    return {"files": files, "head": _git(path, "rev-parse", "HEAD")}


@pytest.fixture(autouse=True)
def loom_dirs(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    loom = tmp_path / "loom"
    monkeypatch.setattr(settings, "code_scip_checkout_dir", str(loom / "checkout"))
    monkeypatch.setattr(settings, "code_repos_root", str(loom / "repos"))
    return loom


@pytest.fixture(autouse=True)
def plain_git(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, ...]]:
    """compiler_tier.git as plain `git -C <checkout>`, its failure as compiler_tier
    raises it."""
    calls: list[tuple[str, ...]] = []

    async def run(cwd: Path, *args: str, timeout_s: float = 600.0, **_kw: Any) -> None:
        calls.append(args)
        done = await asyncio.to_thread(
            subprocess.run,
            ["git", "-C", str(cwd), *args],
            capture_output=True,
            text=True,
            timeout=timeout_s,
        )
        if done.returncode != 0:
            raise ToolOutputError(f"git {args[0]} failed: {(done.stdout + done.stderr)[-500:]}")

    monkeypatch.setattr(compiler_tier, "git", run)
    return calls


def _cfg(**overrides: Any) -> Any:
    return repo_config(namespace="ns", **overrides)


def _refusal(checkout: Path) -> str:
    return (
        f"'{checkout}': permission denied (a checkout the jvm tier did not create, which it "
        "force-checks-out and cleans)"
    )


def test_fresh_checkout(tmp_path: Path) -> None:
    assert tier_checkout.fresh_checkout(tmp_path / "missing")
    empty = tmp_path / "empty"
    empty.mkdir()
    assert tier_checkout.fresh_checkout(empty)
    git_only = tmp_path / "git-only"
    (git_only / ".git" / "objects").mkdir(parents=True)
    assert tier_checkout.fresh_checkout(git_only)
    (git_only / ".git" / "index").write_bytes(b"DIRC")
    assert not tier_checkout.fresh_checkout(git_only)
    beside = tmp_path / "beside"
    (beside / ".git").mkdir(parents=True)
    (beside / "README").write_text("x")
    assert not tier_checkout.fresh_checkout(beside)
    link = tmp_path / "link"
    link.symlink_to(empty)
    assert not tier_checkout.fresh_checkout(link)
    git_link = tmp_path / "git-link"
    git_link.mkdir()
    (git_link / ".git").symlink_to(git_only / ".git")
    assert not tier_checkout.fresh_checkout(git_link)
    assert sorted(os.listdir(empty)) == [] and not os.path.lexists(tmp_path / "missing")


def test_own_checkout_takes_a_fresh_checkout(tmp_path: Path) -> None:
    new = tmp_path / "work" / "new"
    new.mkdir(parents=True)
    cfg = _cfg(scip_checkout_dir=str(new))
    tier_checkout.own_checkout(cfg, new, "jvm", fresh=tier_checkout.fresh_checkout(new))
    assert os.listdir(new) == []
    _git(new, "init", "-q")
    tier_checkout.mark_checkout(new, "jvm")
    marker = new / ".git" / CHECKOUT_MARKER
    assert stat.S_ISREG(os.lstat(marker).st_mode)
    assert stat.S_IMODE(os.lstat(marker).st_mode) == 0o600
    assert marker.read_text().splitlines()[0] == "tier=jvm"
    # a worker killed after `git init` and before the marker
    killed = tmp_path / "work" / "killed"
    killed.mkdir()
    _git(killed, "init", "-q")
    assert tier_checkout.fresh_checkout(killed)
    tier_checkout.own_checkout(_cfg(scip_checkout_dir=str(killed)), killed, "jvm", fresh=True)
    assert not os.path.lexists(killed / ".git" / CHECKOUT_MARKER)


def test_own_checkout_takes_a_derived_path(loom_dirs: Path) -> None:
    cfg = _cfg()
    for path in (
        loom_dirs / "checkout",
        loom_dirs / "checkout-ns",
        loom_dirs / "repos" / "checkout-ns",
        loom_dirs / "checkout.jvm",
    ):
        before = _state(_clone(path))
        tier_checkout.own_checkout(cfg, path, "jvm", fresh=False)
        assert _state(path) == before, path
        assert not os.path.lexists(path / ".git" / CHECKOUT_MARKER)


def test_own_checkout_keeps_a_marked_checkout(tmp_path: Path) -> None:
    checkout = _clone(tmp_path / "work" / "myrepo")
    tier_checkout.mark_checkout(checkout, "jvm")
    marker = checkout / ".git" / CHECKOUT_MARKER
    text, mtime = marker.read_text(), os.lstat(marker).st_mtime_ns
    tier_checkout.own_checkout(_cfg(scip_checkout_dir=str(checkout)), checkout, "jvm", fresh=False)
    assert marker.read_text() == text and os.lstat(marker).st_mtime_ns == mtime


def test_own_checkout_refuses_a_foreign_tree(tmp_path: Path) -> None:
    checkout = _clone(tmp_path / "work" / "myrepo")
    before = _state(checkout)
    with pytest.raises(ToolOutputError) as error:
        tier_checkout.own_checkout(
            _cfg(scip_checkout_dir=str(checkout)), checkout, "jvm", fresh=False
        )
    assert error.value.kind == "permission"
    assert str(error.value) == _refusal(checkout)
    assert _state(checkout) == before
    assert (checkout / "notes.txt").read_text() == "my notes\n"
    assert not os.path.lexists(checkout / ".git" / CHECKOUT_MARKER)


def test_own_checkout_refuses_a_clone_beside_the_derived_paths(loom_dirs: Path) -> None:
    """An operator keeps working clones beside the checkouts Loom makes: a rule by
    directory would accept every one of them."""
    for path in (
        loom_dirs / "myrepo",
        loom_dirs / "repos" / "myrepo",
        loom_dirs / "checkout-other",
    ):
        before = _state(_clone(path))
        with pytest.raises(ToolOutputError) as error:
            tier_checkout.own_checkout(_cfg(scip_checkout_dir=str(path)), path, "jvm", fresh=False)
        assert error.value.kind == "permission" and str(error.value) == _refusal(path)
        assert _state(path) == before, path


def test_own_checkout_refuses_another_tiers_checkout(tmp_path: Path) -> None:
    checkout = _clone(tmp_path / "work" / "myrepo")
    tier_checkout.mark_checkout(checkout, "python")
    with pytest.raises(ToolOutputError) as error:
        tier_checkout.own_checkout(
            _cfg(scip_checkout_dir=str(checkout)), checkout, "jvm", fresh=False
        )
    assert error.value.kind == "permission"
    assert tier_checkout.checkout_tier(checkout) == "python"


def test_checkout_tier_reads_no_link(tmp_path: Path) -> None:
    checkout = _clone(tmp_path / "work" / "myrepo")
    target = tmp_path / "outside"
    target.write_text("tier=jvm\n")
    marker = checkout / ".git" / CHECKOUT_MARKER
    marker.symlink_to(target)
    assert tier_checkout.checkout_tier(checkout) is None
    marker.unlink()
    marker.mkdir()
    assert tier_checkout.checkout_tier(checkout) is None
    assert target.read_text() == "tier=jvm\n"


def test_mark_checkout_replaces_a_link(tmp_path: Path) -> None:
    checkout = _clone(tmp_path / "work" / "myrepo")
    target = tmp_path / "outside"
    target.write_text("someone's file\n")
    (checkout / ".git" / CHECKOUT_MARKER).symlink_to(target)
    tier_checkout.mark_checkout(checkout, "jvm")
    assert tier_checkout.checkout_tier(checkout) == "jvm"
    assert target.read_text() == "someone's file\n"


def test_derived_checkout_resolves_links(
    tmp_path: Path, loom_dirs: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cfg = _cfg()
    derived = loom_dirs / "repos" / "checkout-ns"
    (tmp_path / "elsewhere").symlink_to(derived)
    for path in (
        f"{loom_dirs}/checkout-ns/",
        f"{loom_dirs}/repos/../checkout-ns",
        str(tmp_path / "elsewhere"),
    ):
        assert tier_checkout.derived_checkout(cfg, Path(path), "jvm"), path
    for path in (derived / "sub", loom_dirs / "checkout-nsx"):
        assert not tier_checkout.derived_checkout(cfg, path, "jvm"), path
    # a setting's trailing slash compares equal too
    monkeypatch.setattr(settings, "code_scip_checkout_dir", f"{loom_dirs}/checkout/")
    assert tier_checkout.derived_checkout(cfg, loom_dirs / "checkout", "jvm")
    assert tier_checkout.derived_checkout(cfg, loom_dirs / "checkout-ns", "jvm")
    # a relative setting compares against the working directory
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(settings, "code_scip_checkout_dir", "rel/checkout")
    assert tier_checkout.derived_checkout(_cfg(), tmp_path / "rel" / "checkout", "jvm")
    assert tier_checkout.derived_checkout(_cfg(), tmp_path / "rel" / "checkout-ns", "jvm")
    assert not tier_checkout.derived_checkout(_cfg(), loom_dirs / "checkout", "jvm")


@pytest.mark.asyncio
async def test_move_checkout_forces_and_cleans(tmp_path: Path) -> None:
    checkout = _clone(tmp_path / "work" / "repo")
    (checkout / "Lib.java").write_text("class Lib {}\n")
    _git(checkout, "add", "Lib.java")
    _git(checkout, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "c2")
    head2 = _git(checkout, "rev-parse", "HEAD")
    _git(checkout, "checkout", "-q", "HEAD~1")
    (checkout / "App.java").write_text("edited\n")
    (checkout / "untracked.txt").write_text("u\n")
    (checkout / "target").mkdir()
    (checkout / ".gitignore").write_text("build/\ntarget/\n")
    (checkout / "target" / "App.class").write_text("c\n")
    tier_checkout.mark_checkout(checkout, "jvm")
    await tier_checkout.move_checkout(checkout, head2, timeout_s=60)
    assert _git(checkout, "rev-parse", "HEAD") == head2
    assert _git(checkout, "status", "--porcelain", "--ignored") == ""
    assert tier_checkout.checkout_tier(checkout) == "jvm"


@not_root
@pytest.mark.asyncio
async def test_move_checkout_cleans_a_read_only_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, plain_git: list[tuple[str, ...]]
) -> None:
    checkout = _clone(tmp_path / "work" / "repo")
    head = _git(checkout, "rev-parse", "HEAD")
    (checkout / "build").chmod(0o555)
    opened: list[Path] = []
    real = tier_caches.make_dirs_writable

    def spy(root: Path) -> None:
        opened.append(root)
        real(root)

    monkeypatch.setattr(tier_caches, "make_dirs_writable", spy)
    await tier_checkout.move_checkout(checkout, head, timeout_s=60)
    assert opened == [checkout]
    assert [c[0] for c in plain_git] == ["checkout", "clean", "clean"]
    # the ignored build/ is gone too
    assert _git(checkout, "status", "--porcelain", "--ignored") == ""


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("output", "named"),
    [
        ("warning: failed to remove app/build/x: Permission denied\n", "app/build/x"),
        ("fatal: something else\n", "."),
    ],
)
async def test_clean_failing_twice_names_the_absolute_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, output: str, named: str
) -> None:
    checkout = _clone(tmp_path / "work" / "repo")

    async def failing_clean(cwd: Path, *args: str, **_kw: Any) -> None:
        if args[0] == "clean":
            raise ToolOutputError(f"git clean failed: {output}")

    monkeypatch.setattr(compiler_tier, "git", failing_clean)
    with pytest.raises(ToolOutputError) as error:
        await tier_checkout.move_checkout(checkout, "HEAD", timeout_s=60)
    assert error.value.kind == "permission"
    assert str(error.value) == (
        f"git clean failed twice in the checkout {checkout}: '{checkout}/{named}': "
        "permission denied (the tier cannot remove it)"
    )
