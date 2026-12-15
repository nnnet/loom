"""A compiler tier's own checkout, moved to a commit with nothing an earlier build left:
a forced checkout and `git clean -ffdxq`, each a repository job. The tier cleans only
a tree it created or one at an exact path Loom derives for the entry, marked in the
checkout's git directory, which git clean never touches and a sandboxed job mounts
read-only."""

from __future__ import annotations

import asyncio
import os
import re
import stat
from pathlib import Path
from typing import TYPE_CHECKING

from server.code.app.index import compiler_tier, tier_caches
from server.code.app.index.repo_registry import checkout_dir_for
from server.code.app.index.tier_health import ToolOutputError
from server.code.domain.index.repos import default_checkout_dir, sibling_checkout
from server.settings import settings

if TYPE_CHECKING:
    from server.code.domain.index.repos import RepoConfig

CHECKOUT_MARKER = "loom-tier-checkout"  # in <checkout>/.git/

# git clean's line for a path it could not remove, relative to the checkout
_FAILED_TO_REMOVE = re.compile(r"failed to remove (.+?): ")


def checkout_tier(checkout: Path) -> str | None:
    """The tier `<checkout>/.git/loom-tier-checkout` names (its `tier=<name>` first line),
    read as a cache marker is read (tier_caches.read_marker); None for anything else, a
    `.git` that is not a real directory included."""
    git = checkout / ".git"
    try:
        if not stat.S_ISDIR(os.lstat(git).st_mode):
            return None
    except OSError:
        return None
    return tier_caches.read_marker(git / CHECKOUT_MARKER)


def fresh_checkout(checkout: Path) -> bool:
    """Whether `checkout` holds nothing of anyone's: missing, an empty directory, or a
    directory whose only entry is a `.git` directory with no `index` file (what
    _prepare_checkout's `git init` leaves when a worker dies before the marker: nothing
    is checked out). Reads only; links are not followed, and what cannot be read is not
    fresh."""
    git = checkout / ".git"
    try:
        mode = os.lstat(checkout).st_mode
    except FileNotFoundError:
        return True
    except OSError:
        return False
    if not stat.S_ISDIR(mode):
        return False
    try:
        names = os.listdir(checkout)
        if names != [".git"]:
            return not names
        if not stat.S_ISDIR(os.lstat(git).st_mode):
            return False
    except OSError:
        return False
    try:
        os.lstat(git / "index")
    except FileNotFoundError:
        return True
    except OSError:
        return False
    return False


def derived_checkout(cfg: RepoConfig, checkout: Path, tier: str) -> bool:
    """Whether `checkout` equals, compared resolved, one of the exact paths Loom derives
    for this entry's checkouts: code_scip_checkout_dir; <its directory>/checkout-<ns>
    (an operator entry's default, default_checkout_dir); <code_repos_root>/checkout-<ns>
    (repo_registry.checkout_dir_for); sibling_checkout(<the entry's base checkout>,
    `tier`), the base being cfg.scip_checkout_dir or code_scip_checkout_dir. A directory
    that only sits beside them is not derived."""
    scalar = settings.code_scip_checkout_dir
    derived = (
        scalar,
        default_checkout_dir(scalar, cfg.namespace),
        checkout_dir_for(cfg.namespace),
        sibling_checkout(cfg.scip_checkout_dir or scalar, tier),
    )
    # realpath makes each absolute against the working directory, as checkout_for's
    # callers do, and folds a trailing slash, a `..` segment and a link
    return os.path.realpath(checkout) in {os.path.realpath(p) for p in derived if p}


def own_checkout(cfg: RepoConfig, checkout: Path, tier: str, *, fresh: bool) -> None:
    """Decide, before _prepare_checkout or git touches it, whether the tier may take the
    checkout: it was fresh before this pass (`fresh`); or its marker names `tier`; or
    derived_checkout. Writes nothing. Anything else raises ToolOutputError with kind
    "permission", naming the checkout."""
    if fresh or checkout_tier(checkout) == tier or derived_checkout(cfg, checkout, tier):
        return
    raise ToolOutputError(
        f"'{checkout}': permission denied (a checkout the {tier} tier did not create, "
        "which it force-checks-out and cleans)",
        kind="permission",
    )


def mark_checkout(checkout: Path, tier: str) -> None:
    """The checkout's marker, written as a cache marker is (tier_caches.write_marker:
    whatever was at its path removed, mode 0600, never through a link at `.git`). The
    worker calls it after resolve_checkout (which initialized a fresh tree) and after
    every job."""
    tier_caches.write_marker(
        checkout / ".git",
        CHECKOUT_MARKER,
        tier,
        "Loom compiler-tier checkout: cleaned on every pass",
    )


async def move_checkout(checkout: Path, target: str, *, timeout_s: float) -> None:
    """The tree at `target` with nothing an earlier build left: `git checkout --force`,
    then `git clean -ffdxq`, each through compiler_tier.git. A clean that fails runs once
    more after tier_caches.make_dirs_writable(checkout) (a build can leave a directory
    without write permission); a second failure raises kind "permission" with
    _clean_refused's text."""
    await compiler_tier.git(checkout, "checkout", "--force", target, timeout_s=timeout_s)
    try:
        await compiler_tier.git(checkout, "clean", "-ffdxq", timeout_s=timeout_s)
        return
    except ToolOutputError:
        await asyncio.to_thread(tier_caches.make_dirs_writable, checkout)
    try:
        await compiler_tier.git(checkout, "clean", "-ffdxq", timeout_s=timeout_s)
    except ToolOutputError as e:
        raise ToolOutputError(_clean_refused(checkout, str(e)), kind="permission") from None


def _clean_refused(checkout: Path, text: str) -> str:
    """The second clean's failure, naming the checkout and the absolute path of the first
    path git could not remove (git prints it relative to the checkout; `.` when it names
    none), so the operator finds it without knowing which tier's tree it was."""
    found = _FAILED_TO_REMOVE.search(text)
    path = found.group(1) if found else "."
    return (
        f"git clean failed twice in the checkout {checkout}: '{checkout}/{path}': "
        "permission denied (the tier cannot remove it)"
    )
