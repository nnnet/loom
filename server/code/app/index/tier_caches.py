"""Per-entry directories of the compiler tiers that keep build caches across passes
(Go's module cache, the JVM tier's): <root>/<org>/<namespace>, one per entry, never
shared between repositories, each marked with its tier, so that a sweep or a full run
touches only what that tier made. Every operation is link-safe: a job without the
sandbox can write its entry directory, so what it plants there is unlinked, never
followed. A mode changes through an `O_PATH | O_NOFOLLOW` descriptor where `os.O_PATH`
exists (Linux, which has no `lchmod`; a directory of mode 0000 opens for reading to
nobody but root), and through `lchmod` of a path `lstat` shows is a directory where it
does not (macOS)."""

from __future__ import annotations

import contextlib
import errno
import os
import shutil
import stat
from pathlib import Path
from typing import Any, NamedTuple

from server.code.app.index.sandbox import _spellings
from server.code.app.index.tier_health import ToolOutputError
from server.code.app.index.untrusted_files import open_regular
from server.core.env_file import env_file_path
from server.core.paths import REPO_ROOT
from server.settings import settings

MARKER = ".loom-tier-cache"
# The largest marker file read; the tier writes one line naming it and one about the entry.
_MARKER_BYTES = 4096


class CacheRoot(NamedTuple):
    setting: str  # the settings field that names the root
    tier: str  # the tier its markers name
    switch: str  # that tier's switch


# Every cache root; no root may be, hold or sit in another (unsafe_root).
CACHE_ROOTS: tuple[CacheRoot, ...] = (
    CacheRoot("code_scip_go_modcache", "go", "code_scip_go_delta_enabled"),
)


def entry_dir(root: str, cfg: Any) -> Path:
    """The entry's directory under `root`, absolute against the working directory."""
    return Path(root).absolute().joinpath(cfg.org, cfg.namespace)


def unsafe_root(root: str, setting: str = "") -> str:
    """'' when `root` may hold entry directories; otherwise why not: it is `/`; it is or
    holds HOME, the Loom install (REPO_ROOT), code_repos_root, code_scip_checkout_dir or
    the env file; or it is, holds or sits in the root of a CACHE_ROOTS row other than
    `setting`'s. Each path is compared in every spelling, as the sandbox's toolchain
    check compares them."""
    forms = _spellings(Path(root))
    if any(p == p.parent for p in forms):
        return f"{root} is the filesystem root"
    held = (
        ("HOME", str(Path.home())),
        ("the Loom install", str(REPO_ROOT)),
        ("code_repos_root", settings.code_repos_root),
        ("code_scip_checkout_dir", settings.code_scip_checkout_dir),
        ("the env file", env_file_path() or ""),
    )
    for name, path in held:
        if path and any(q.is_relative_to(p) for q in _spellings(Path(path)) for p in forms):
            return f"{root} is or holds {name} ({path})"
    for cache in CACHE_ROOTS:
        other = str(getattr(settings, cache.setting) or "")
        if cache.setting == setting or not other:
            continue
        theirs = _spellings(Path(other))
        if any(q.is_relative_to(p) or p.is_relative_to(q) for q in theirs for p in forms):
            return f"{root} is, holds or sits in {cache.setting} ({other})"
    return ""


def read_marker(path: Path) -> str | None:
    """The tier a marker file names: the `tier=<name>` first line of a regular file at
    `path`, opened with untrusted_files.open_regular. None when that path is missing, a
    link or anything but a regular file, larger than `_MARKER_BYTES` (a marker the tier
    wrote is about 80 bytes), cannot be read (an entry without search permission), or its
    first line names no tier."""
    try:
        fd, _ = open_regular(path, _MARKER_BYTES)
        try:
            head = os.read(fd, _MARKER_BYTES)
        finally:
            os.close(fd)
    except OSError:  # FileRefused included
        return None
    key, _, tier = head.split(b"\n", 1)[0].decode("utf-8", "replace").partition("=")
    if key != "tier":
        return None
    return tier.strip() or None


def write_marker(directory: Path, name: str, tier: str, about: str) -> None:
    """A new regular file `name` in `directory`, mode 0600, holding `tier=<tier>` and
    `about`: whatever was at its path removed first (remove_tree), and `directory` a
    real directory, never a link to one."""
    folder = _open_dir(directory)
    try:
        remove_tree(directory / name)
        fd = os.open(
            name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=folder
        )
    finally:
        os.close(folder)
    try:
        os.fchmod(fd, 0o600)  # against the umask
        os.write(fd, f"tier={tier}\n{about}\n".encode())
    finally:
        os.close(fd)


def marker_tier(entry: Path) -> str | None:
    """The tier the entry's marker names (read_marker of <entry>/MARKER)."""
    return read_marker(entry / MARKER)


def ensure_entry(root: str, cfg: Any, tier: str) -> Path:
    """The entry directory, ready for `tier`, in this order: `root` and its parents
    created as needed (their modes left alone); <root>/<org> checked, created if missing
    and set to 0700; the entry checked, then tested: a new entry passes, an existing one
    passes when it is the tier's already (marker_tier == tier) or empty (a worker killed
    before the marker); only a passing entry is set to 0700 and gets the marker.
    Raises ToolOutputError with kind "permission" for a link or non-directory at <org>
    or at the entry, and for an entry that another tier or no tier marked and that holds
    anything or cannot be listed: the tier writes into no directory that holds what it
    did not make, and leaves the mode of one it refuses as it was."""
    entry = entry_dir(root, cfg)
    os.makedirs(entry.parent.parent, exist_ok=True)
    _new_dir(entry.parent)
    _chmod_dir(entry.parent, 0o700)  # before the entry below it can be reached
    if not _new_dir(entry) and marker_tier(entry) != tier and not _empty(entry):
        raise ToolOutputError(
            f"'{entry}': permission denied (a directory the {tier} tier did not create, "
            "where it keeps its cache)",
            kind="permission",
        )
    restore_marker(entry, tier, cfg)
    return entry


def restore_marker(entry: Path, tier: str, cfg: Any) -> None:
    """The marker written again after a job, whatever the job left at its path (nothing,
    a link, a file, a directory: removed first), after the entry's mode is set to 0700
    again. Only for an entry that ensure_entry accepted earlier in the same pass, which
    is what makes that mode reset safe."""
    _chmod_dir(entry, 0o700)
    about = f"Loom compiler-tier cache of {cfg.org}/{cfg.namespace}: removed with its entry"
    write_marker(entry, MARKER, tier, about)


def empty_entry(entry: Path) -> None:
    """Every child of `entry` removed with remove_tree, the marker kept."""
    with os.scandir(entry) as found:
        children = [Path(child.path) for child in found if child.name != MARKER]
    for child in children:
        remove_tree(child)


def ensure_dir(path: Path) -> Path:
    """`path` a real directory, mode 0700: a link or non-directory there is unlinked first
    (a job planted it), and an existing directory is kept."""
    try:
        kept = stat.S_ISDIR(os.lstat(path).st_mode)
        if not kept:
            os.unlink(path)
    except FileNotFoundError:
        kept = False
    if not kept:
        os.mkdir(path, 0o700)
    _chmod_dir(path, 0o700)
    return path


def remove_tree(path: Path) -> None:
    """Remove `path` and everything below it, links not followed. A link or non-directory
    at `path` itself is unlinked. When a directory below cannot be listed or emptied (a
    build left it without read, write or search permission; Go makes its module cache
    read-only), the tree is opened up and removed again; a second failure raises
    ToolOutputError with kind "permission" naming the full path. Absent is fine."""
    try:
        is_dir = stat.S_ISDIR(os.lstat(path).st_mode)
    except FileNotFoundError:
        return
    failed: list[str] = []

    def note(_func: Any, where: str, exc: BaseException) -> None:
        # the descriptor walk's own error names a basename; `where` is the full path
        failed.append(where)
        raise exc

    try:
        if not is_dir:
            # shutil.rmtree refuses a link at its top, and a retry would refuse it again
            os.unlink(path)
            return
        try:
            shutil.rmtree(path)
            return
        except OSError:
            # an rmtree handler cannot retry an unreadable directory: open up, then again
            _open_up(path)
        shutil.rmtree(path, onexc=note)
    except OSError:
        raise ToolOutputError(
            f"'{failed[0] if failed else path}': permission denied (the tier cannot remove it)",
            kind="permission",
        ) from None


def fresh_dir(path: Path) -> Path:
    """`path` emptied (remove_tree) and created again, mode 0700. The mkdir fails when
    anything appeared at the path in between."""
    remove_tree(path)
    os.mkdir(path, 0o700)
    _chmod_dir(path, 0o700)
    return path


def make_dirs_writable(root: Path) -> None:
    """Give every directory under `root` its owner's read, write and search bits, with
    `.git` at the top and links left alone: what lets `git clean` remove what a build
    left read-only."""
    _open_up(root, skip_top=(".git",))


def _open_dir(path: Path) -> int:
    """A descriptor naming the directory at `path` itself: a link there does not open.
    O_PATH needs no permission on the directory; without O_PATH it opens for reading, so
    the directory must be readable: restore_marker sets the entry to 0700 first, and a
    checkout's .git is the worker's own."""
    return os.open(path, getattr(os, "O_PATH", os.O_RDONLY) | os.O_DIRECTORY | os.O_NOFOLLOW)


def _chmod_dir(path: Path, mode: int) -> None:
    """Set the mode of the directory at `path`, never of what a link there names. With
    O_PATH the change goes through the descriptor's /proc/self/fd entry: os.fchmod
    refuses an O_PATH descriptor, and the worker runs outside the sandbox, where /proc is
    mounted. Without it, lchmod changes the path once lstat shows a directory there: a
    link swapped in between gets the mode itself, and what it names keeps its own."""
    if not hasattr(os, "O_PATH"):
        if not stat.S_ISDIR(os.lstat(path).st_mode):
            raise NotADirectoryError(errno.ENOTDIR, os.strerror(errno.ENOTDIR), str(path))
        os.chmod(path, mode, follow_symlinks=False)
        return
    fd = _open_dir(path)
    try:
        os.chmod(f"/proc/self/fd/{fd}", mode)
    except OSError as e:  # named by the directory, not the descriptor's /proc entry
        raise OSError(e.errno, e.strerror, str(path)) from None
    finally:
        os.close(fd)


def _open_up(root: Path, skip_top: tuple[str, ...] = ()) -> None:
    """The owner's read, write and search bits on `root` and every directory below it,
    each set before the walk lists it, links and the top-level names in `skip_top` left
    alone. A directory whose mode cannot change is passed over: what then cannot be
    removed names itself."""
    top = str(root)
    with contextlib.suppress(OSError):
        _chmod_dir(root, stat.S_IMODE(os.lstat(root).st_mode) | 0o700)
    for where, dirnames, _files in os.walk(top, topdown=True, followlinks=False):
        if where == top:
            dirnames[:] = [d for d in dirnames if d not in skip_top]
        for name in dirnames:
            path = Path(where, name)
            with contextlib.suppress(OSError):
                mode = os.lstat(path).st_mode
                if stat.S_ISDIR(mode):  # a link to a directory is listed here too
                    _chmod_dir(path, stat.S_IMODE(mode) | 0o700)


def _new_dir(path: Path) -> bool:
    """True when `path` was missing and is now a new directory (0700); False for an
    existing real directory. A link or anything else there is refused."""
    try:
        mode = os.lstat(path).st_mode
    except FileNotFoundError:
        os.mkdir(path, 0o700)  # fails when anything appeared at the path in between
        return True
    if not stat.S_ISDIR(mode):
        raise ToolOutputError(
            f"'{path}': permission denied (a link or not a directory where the tier keeps "
            "its cache)",
            kind="permission",
        )
    return False


def _empty(entry: Path) -> bool:
    """Whether `entry` lists nothing; one it cannot list is not empty."""
    try:
        with os.scandir(entry) as found:
            return next(found, None) is None
    except OSError:
        return False
