"""Async git plumbing against a bare clone (the ingest worker's data source).

All operations shell out to `git` with asyncio subprocesses — no GitPython
dependency, no working tree. The bare clone is created by `loom code init`
and fetched by the code_ingest worker each pass. Every helper is read-only
except fetch().
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import errno
import fnmatch
import logging
import os
import re
import signal
import struct
import tempfile
import time
from collections.abc import Callable, Collection, Iterable, Sequence
from dataclasses import dataclass
from itertools import batched
from pathlib import Path
from typing import TypedDict

from server.code.app.index.git_proxy import GitProxyRefused, NetworkGit
from server.settings import settings

logger = logging.getLogger("loom.code_index.git")

_SHA40 = re.compile(r"[0-9a-f]{40}")


class GitError(RuntimeError):
    """A git call that failed; `returncode` is git's exit status when git exited, and
    `stderr` what it printed there."""

    def __init__(self, message: str, returncode: int | None = None, stderr: str = "") -> None:
        super().__init__(message)
        self.returncode = returncode
        self.stderr = stderr


class ArgumentsTooLong(GitError):
    """A git command whose arguments are past the system's limit (E2BIG)."""


class PathsTooLong(ArgumentsTooLong):
    """One whose paths alone are past it, whatever else it is given."""


class GitTimedOut(GitError):
    """A git call that ran past its time limit; whether that is a limit or a failed read
    is the caller's to say."""


class GrepTimedOut(GitTimedOut):
    """A `git grep` that ran past its time."""


# Git C-quotes a path holding non-ASCII bytes ("src/caf\303\251.py") unless told
# otherwise, and a quoted name reads back as a missing file. Every command names
# paths verbatim; the path listings below also read NUL-separated records, so a
# tab or newline in a name survives.
UNQUOTED_PATHS = ("-c", "core.quotePath=false")

LINK_MODE = "120000"  # a symbolic link's mode in a tree (`ls_tree_modes`)


def nul_fields(out: str) -> list[str]:
    """The records of a `-z` listing."""
    return [f for f in out.split("\0") if f]


# An object id, full or abbreviated (git accepts 4+ hex digits): what the range
# helpers take. Their inputs are stored watermarks and a caller's `commit`.
_OBJECT_ID = re.compile(r"[0-9a-fA-F]{4,64}")


def _object_id(value: str) -> str:
    """`value` if it is an object id, else GitError before git runs."""
    if not _OBJECT_ID.fullmatch(value or ""):
        raise GitError(f"not an object id: {str(value)[:80]!r}")
    return value


def _is_rev(value: str) -> bool:
    """Whether git can take `value` as a revision argument and not as an
    option: a value starting with `-` (`--output=<path>` writes a file) is not."""
    return bool(value) and not value.startswith("-")


def _rev(value: str) -> str:
    """`value` if `_is_rev`, else GitError before git runs."""
    if not _is_rev(value):
        raise GitError(f"not a revision: {str(value)[:80]!r}")
    return value


def add_git_config(env: dict[str, str], key: str, value: str) -> None:
    """Append one `-c key=value` to `env` through GIT_CONFIG_COUNT / _KEY_n / _VALUE_n."""
    n = int(env.get("GIT_CONFIG_COUNT", "0"))
    env[f"GIT_CONFIG_KEY_{n}"] = key
    env[f"GIT_CONFIG_VALUE_{n}"] = value
    env["GIT_CONFIG_COUNT"] = str(n + 1)


def is_local_remote(remote: str) -> bool:
    """A remote that is a path on this host (an operator's local mirror). As git
    reads it: no `scheme://` and no `host:` before the first slash (`mirror.git`
    and `dir/repo` are relative paths, `git@host:a/b` is ssh)."""
    if remote.startswith("file://"):
        return True
    return bool(remote) and "://" not in remote and ":" not in remote.split("/", 1)[0]


def job_remote(remote: str) -> str:
    """`remote` as a repository job names it and `remote_access` mounts it: a local
    path made absolute, since a macOS job runs in its scratch directory. A `file://`
    URL already names an absolute path, as git reads it."""
    if is_local_remote(remote) and not remote.startswith("file://"):
        return os.path.abspath(remote)
    return remote


def auth_env(token: str = "", remote: str = "https://github.com/") -> dict[str, str]:
    """The environment every repository-job git runs with. It inherits nothing
    from the server but PATH, HOME, LANG and TMPDIR; git's messages are English
    (LC_MESSAGES=C), since callers match their text; no system or global git config
    is read; only the https and ssh transports are allowed (plus local paths when
    `remote` itself is one), so `ext::`, `file://` and the rest are refused for
    submodules and redirects too. GIT_TERMINAL_PROMPT=0 makes a missing credential a
    failure, not a hang.

    `token` rides an `http.<url>.extraheader` keyed to the remote's owner
    (`https://host/owner/`; the whole host for a remote with no owner path), so
    it appears in no argv, no remote URL, no stored config and no
    `code_index_state.repo_remote`, and git sends it to that owner's
    repositories only: a submodule URL elsewhere on the host gets none.
    Git matches the prefix byte for byte, so an owner spelled in another case
    gets none either."""
    env = {k: os.environ[k] for k in ("PATH", "HOME", "LANG", "TMPDIR") if k in os.environ}
    env["LC_MESSAGES"] = "C"
    env["GIT_TERMINAL_PROMPT"] = "0"
    env["GIT_CONFIG_NOSYSTEM"] = "1"
    env["GIT_CONFIG_GLOBAL"] = os.devnull
    # The system config this replaces is where the image trusted mounted repos
    # owned by another uid; inside the sandbox every file has a foreign owner.
    add_git_config(env, "safe.directory", "*")
    add_git_config(env, "protocol.allow", "never")
    add_git_config(env, "protocol.https.allow", "always")
    add_git_config(env, "protocol.ssh.allow", "always")
    if is_local_remote(remote):
        add_git_config(env, "protocol.file.allow", "always")
    if settings.code_git_ca_file:
        # The system config this replaces is where a host trusts a private authority;
        # the proxy's bundle, appended later, wins (git keeps a key's last value).
        add_git_config(env, "http.sslCAInfo", settings.code_git_ca_file)
    if not token or not remote.startswith(("https://", "http://")):
        return env
    parts = remote.split("/")
    host = parts[2]
    owner = parts[3] if len(parts) > 4 else ""
    username = {
        "github.com": "x-access-token",
        "gitlab.com": "oauth2",
        "bitbucket.org": "x-token-auth",
    }.get(host.split(":", 1)[0].lower(), "oauth2")
    basic = base64.b64encode(f"{username}:{token}".encode()).decode()
    scope = f"https://{host}/{owner}/" if owner else f"https://{host}/"
    add_git_config(env, f"http.{scope}.extraheader", f"AUTHORIZATION: basic {basic}")
    return env


def git_config_env() -> dict[str, str]:
    """`auth_env`'s git settings alone (no token), for a harness environment
    built from scratch: the git a build or `go mod download` runs gets them too."""
    return {k: v for k, v in auth_env().items() if k.startswith("GIT_")}


class RemoteAccess(TypedDict, total=False):
    """The `sandbox.JobOptions` a job talking to a remote needs."""

    readonly: list[Path]
    network: bool
    allow_remote_port: int | None
    network_git: NetworkGit


def remote_access(remote: str, proxy_identity: str = "") -> RemoteAccess:
    """`sandbox.run_job` arguments for a git job talking to `remote`: a local mirror is
    mounted read-only, any other remote is reached through the egress proxy, or, with
    LOOM_CODE_GIT_PROXY_URL, through that proxy as `proxy_identity` (the entry's
    `git_proxy_identity`; '' is the deployment's default)."""
    if is_local_remote(remote):
        return {"readonly": [Path(job_remote(remote).removeprefix("file://"))]}
    return {
        "network": True,
        "allow_remote_port": remote_port(remote),
        "network_git": NetworkGit(remote, proxy_identity),
    }


# A local fetch, ls-remote or clone starts upload-pack in the source repository with
# the environment's config cleared, so auth_env's safe.directory does not reach it
# and a repository another uid owns (one the host operator made) is refused as
# dubious. It gets the setting on its own command line instead.
_LOCAL_UPLOAD_PACK = "git -c 'safe.directory=*' upload-pack"


def upload_pack_args(remote: str) -> list[str]:
    """The `--upload-pack` a fetch, ls-remote or clone from `remote` needs."""
    return [f"--upload-pack={_LOCAL_UPLOAD_PACK}"] if is_local_remote(remote) else []


def remote_port(remote: str) -> int | None:
    """The port a network remote is reached on: an explicit `:port`, else 443
    for https and 22 for ssh. None for a local path."""
    if is_local_remote(remote):
        return None
    if "://" not in remote:
        return 22  # scp-style user@host:path
    scheme, rest = remote.split("://", 1)
    authority = rest.split("/", 1)[0].rsplit("@", 1)[-1]
    if authority.rsplit(":", 1)[-1].isdigit() and not authority.endswith("]"):
        return int(authority.rsplit(":", 1)[-1])
    return 22 if scheme == "ssh" else 443


async def communicate_or_kill(
    proc: asyncio.subprocess.Process,
    stdin: bytes | None = None,
    *,
    timeout_s: float,
    group: bool = False,
) -> tuple[bytes, bytes]:
    """`proc.communicate(stdin)` bounded by `timeout_s` (TimeoutError past it). On
    any exit that is not a normal finish — the timeout, the caller's cancellation (a
    `code.refresh` whose wait gave up, a dropped fan-out), any error — the child is
    killed and reaped, so no git process outlives the call that started it. With
    `group` (a child started in its own session) its whole process group is killed."""
    talk = proc.communicate(stdin) if stdin is not None else proc.communicate()
    try:
        return await asyncio.wait_for(talk, timeout=timeout_s)
    except BaseException:
        await kill_and_reap(proc, group=group)
        raise


async def kill_and_reap(proc: asyncio.subprocess.Process, *, group: bool = False) -> None:
    """Kill a child that is still running (with `group`, its whole process group first)
    and wait for it, so it leaves no zombie."""
    if group:
        with contextlib.suppress(ProcessLookupError, PermissionError):
            os.killpg(proc.pid, signal.SIGKILL)
    await _kill(proc)


async def _kill(proc: asyncio.subprocess.Process) -> None:
    """Kill a child that is still running and wait for it, so it leaves no zombie."""
    if proc.returncode is None:
        with contextlib.suppress(ProcessLookupError):
            proc.kill()
        await proc.wait()


def _redact(text: str, token: str) -> str:
    if token and token in text:
        text = text.replace(token, "<token>")
    return text


async def _git(
    git_dir: str,
    *args: str,
    timeout_s: float | None = None,
    remote: str = "",
    token: str = "",
    stdin: bytes | None = None,
    index_file: str = "",
    proxy_identity: str = "",
) -> str:
    """A git command on the bare clone. With `remote` it talks to that remote, so it
    runs as a repository job (sandbox.run_job): the network only through the egress
    proxy, the clone the one writable path, `token` for the remote's owner
    (`auth_env`), `proxy_identity` for an operator's git proxy (`remote_access`). A
    local command reads and writes `index_file` as its index when given. `timeout_s`
    defaults to `code_git_timeout_s`."""
    if timeout_s is None:
        timeout_s = settings.code_git_timeout_s
    if remote:
        # A repository job runs in its scratch directory on macOS: a relative path
        # would name a directory there.
        git_dir = await asyncio.to_thread(os.path.abspath, git_dir)
        named = job_remote(remote)
        args = tuple(named if a == remote else a for a in args)
        remote = named
    extra = upload_pack_args(remote)
    argv = ["git", *UNQUOTED_PATHS, "--git-dir", git_dir, args[0], *extra, *args[1:]]
    label = " ".join(args[:2])
    returncode: int | None
    if remote:
        returncode, out, err = await _network_git(
            argv, label, git_dir, remote, token, stdin, timeout_s, proxy_identity
        )
    else:
        env = auth_env()
        if index_file:
            env["GIT_INDEX_FILE"] = index_file
        proc = await asyncio.create_subprocess_exec(
            *argv,
            stdin=asyncio.subprocess.PIPE if stdin is not None else None,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=env,
        )
        try:
            out, err = await communicate_or_kill(proc, stdin, timeout_s=timeout_s)
        except TimeoutError:
            raise GitTimedOut(f"git {label} timed out after {timeout_s}s") from None
        returncode = proc.returncode
    if returncode != 0:
        stderr = _redact(err.decode("utf-8", "replace"), token)[:500]
        raise GitError(f"git {' '.join(args[:3])} rc={returncode}: {stderr}", returncode, stderr)
    return (out or b"").decode("utf-8", "replace")


async def _network_git(
    argv: list[str],
    label: str,
    git_dir: str,
    remote: str,
    token: str,
    stdin: bytes | None,
    timeout_s: float,
    proxy_identity: str,
) -> tuple[int, bytes, bytes]:
    from server.code.app.index.sandbox import run_job

    env = auth_env(token, remote)
    # A fetch of fewer than `fetch.unpackLimit` objects (100 by default) is stored as
    # loose objects, and a checkout shares only the mirror's packs.
    add_git_config(env, "fetch.unpackLimit", "1")
    try:
        done = await run_job(
            argv,
            env=env,
            timeout_s=timeout_s,
            writable=[Path(git_dir)],
            stdin=stdin,
            keep_stdout=True,
            **remote_access(remote, proxy_identity),
        )
    except TimeoutError:
        raise GitTimedOut(f"git {label} timed out after {timeout_s}s") from None
    except GitProxyRefused as e:
        # The fixed reason, as any failed fetch: the tier's health records it.
        raise GitError(e.reason) from None
    return done.returncode, done.stdout, done.stderr


async def run(git_dir: str, *args: str, timeout_s: float | None = None) -> str:
    """A read-only git command's stdout (blame_range's blame, rev-list and ref reads).
    Same runner, timeout and error shape as the module's own readers; no token — the
    bare mirror is local."""
    return await _git(git_dir, *args, timeout_s=timeout_s)


async def _read_until(
    git_dir: str,
    args: tuple[str, ...],
    take: Callable[[bytes], bool],
    *,
    timeout_s: float | None = None,
) -> tuple[bool, int | None, bytes]:
    """Run a read-only git command and hand each piece of its stdout to `take`, which
    says whether to stop: (stopped, the exit code, stderr). A stopped command is killed;
    either way it is reaped. A timeout is a GitTimedOut."""
    proc = await asyncio.create_subprocess_exec(
        "git",
        *UNQUOTED_PATHS,
        "--git-dir",
        git_dir,
        *args,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        env=auth_env(),
    )
    assert proc.stdout is not None
    stopped = False
    try:
        async with asyncio.timeout(settings.code_git_timeout_s if timeout_s is None else timeout_s):
            while not stopped and (piece := await proc.stdout.read(65536)):
                stopped = take(piece)
    except TimeoutError:
        await _kill(proc)
        raise GitTimedOut(f"git {args[0] if args else ''} timed out") from None
    except BaseException:
        await _kill(proc)
        raise
    if stopped:
        proc.kill()  # the reap below drains what git still wrote
    err = b""
    try:
        _out, err = await communicate_or_kill(proc, timeout_s=10.0)
    except TimeoutError:
        pass  # killed and reaped; what was read stands
    return stopped, proc.returncode, err


def _git_error(returncode: int | None, err: bytes) -> GitError:
    msg = err.decode("utf-8", "replace").strip()[:500]
    return GitError(msg or f"git exited {returncode}", returncode, msg)


async def run_bounded(
    git_dir: str,
    *args: str,
    max_bytes: int,
    timeout_s: float | None = None,
    check: bool = False,
) -> tuple[str, bool]:
    """A read-only git command whose stdout is read up to `max_bytes` and then cut:
    (text, truncated). A diff of a huge merge must not hold the request or the process's
    memory hostage. A non-zero exit with nothing read is a GitError; with `check`, so is
    one after output (what was read may be partial). A cut stream is not."""
    chunks: list[bytes] = []
    got = 0

    def take(piece: bytes) -> bool:
        nonlocal got
        chunks.append(piece)
        got += len(piece)
        return got > max_bytes

    truncated, returncode, err = await _read_until(git_dir, args, take, timeout_s=timeout_s)
    if not truncated and returncode not in (0, None) and (got == 0 or check):
        raise _git_error(returncode, err)
    return b"".join(chunks)[:max_bytes].decode("utf-8", "replace"), truncated


async def grep_paths(
    git_dir: str,
    rev: str,
    literal: str | Sequence[str],
    pathspecs: tuple[str, ...],
    *,
    limit: int = 50,
    timeout_s: float = 20.0,
    literal_paths: bool = False,
    word: bool = False,
    extended: bool = False,
) -> list[str]:
    """Paths at `rev` whose content contains `literal`, or one of several (fixed strings,
    or extended regular expressions with `extended`; case sensitive; as a whole word with
    `word`), under `pathspecs` (file paths taken as written with `literal_paths`, else
    pathspecs with their magic) — `git grep -l -F` (`-E`).
    Exit 1 with nothing on stderr is git's "no match", not an error."""
    literals = [literal] if isinstance(literal, str) else list(literal)
    # several are lines of source, which may hold a literal: an error names their count
    shown = literal[:40] if isinstance(literal, str) else f"{len(literals)} literals"
    try:
        proc = await asyncio.create_subprocess_exec(
            "git",
            *UNQUOTED_PATHS,
            *(["--literal-pathspecs"] if literal_paths else []),
            "--git-dir",
            git_dir,
            "grep",
            "-l",
            "-z",
            "-E" if extended else "-F",
            *(["-w"] if word else []),
            *(arg for one in literals for arg in ("-e", one)),
            _rev(rev),
            "--",
            *pathspecs,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=auth_env(),
        )
    except OSError as e:  # an argument list past the system's limit, or no git to run
        if e.errno == errno.E2BIG:
            # an argument counts its bytes, its NUL and its pointer
            alone = sum(len(os.fsencode(p)) + 1 + struct.calcsize("P") for p in pathspecs)
            kind = PathsTooLong if alone > os.sysconf("SC_ARG_MAX") else ArgumentsTooLong
            raise kind(f"git grep {shown}: {len(pathspecs)} paths") from None
        logger.warning("git grep did not start: %s", e)  # the cause, for the operator
        raise GitError(f"git grep {shown} did not start") from None
    try:
        out, err = await communicate_or_kill(proc, timeout_s=timeout_s)
    except TimeoutError:
        raise GrepTimedOut(f"git grep {shown} timed out") from None
    if proc.returncode == 1 and not err.strip():
        return []
    if proc.returncode != 0:
        raise GitError(f"git grep rc={proc.returncode}: {err.decode('utf-8', 'replace')[:300]}")
    paths: list[str] = []
    for rec in nul_fields(out.decode("utf-8", "replace")):
        # `<rev>:<path>`, NUL-terminated: a path with a quote, tab or newline as written
        paths.append(rec.split(":", 1)[1] if ":" in rec else rec)
        if len(paths) >= limit:
            break
    return paths


async def is_ancestor(
    git_dir: str, ancestor: str, descendant: str, *, timeout_s: float = 20.0
) -> bool | None:
    """Whether `ancestor` is reachable from `descendant` — `git merge-base
    --is-ancestor` (the descendant check behind code.first_build). Exit 0 is yes, 1 is
    no; anything else (a commit the mirror does not hold, a value that is not a
    revision) is None, never a guess."""
    if not (_is_rev(ancestor) and _is_rev(descendant)):
        return None
    proc = await asyncio.create_subprocess_exec(
        "git",
        "--git-dir",
        git_dir,
        "merge-base",
        "--is-ancestor",
        ancestor,
        descendant,
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.PIPE,
        env=auth_env(),
    )
    try:
        await communicate_or_kill(proc, timeout_s=timeout_s)
    except TimeoutError:
        raise GitTimedOut("git merge-base --is-ancestor timed out") from None
    if proc.returncode == 0:
        return True
    if proc.returncode == 1:
        return False
    return None


async def has_commit(git_dir: str, sha: str) -> bool:
    """Whether the mirror holds `sha` (an old commit is gone after a history rewrite and
    a re-clone). A mirror git cannot read raises GitError: that is not a lost commit."""
    return bool(_SHA40.fullmatch(sha.strip().lower())) and not await missing_commits(git_dir, [sha])


async def release_containing(git_dir: str, sha: str, *, timeout_s: float = 3.0) -> str:
    """The first release line (`X.Y`) whose stable or LTS tags contain `sha`, or '' when
    no release tag does yet. ~21 ms on a mirror with 1,379 tags and a commit-graph."""
    out = await run(
        git_dir,
        "tag",
        "--contains",
        _rev(sha),
        "--list",
        "v*-stable",
        "--list",
        "v*-lts",
        timeout_s=timeout_s,
    )
    lines: list[tuple[int, int]] = []
    for tag in out.split():
        m = re.match(r"v(\d+)\.(\d+)\.", tag)
        if m:
            lines.append((int(m.group(1)), int(m.group(2))))
    if not lines:
        return ""
    major, minor = min(lines)
    return f"{major}.{minor}"


async def branches_containing(git_dir: str, sha: str, *, timeout_s: float = 20.0) -> list[str]:
    """The mirror's branch heads that contain `sha` (`git branch --contains`),
    short names; a sha the mirror does not hold is a GitError."""
    out = await _git(
        git_dir,
        "branch",
        "--contains",
        _rev(sha),
        "--format=%(refname:short)",
        timeout_s=timeout_s,
    )
    return [ln.strip() for ln in out.splitlines() if ln.strip()]


async def fetch(
    git_dir: str, remote: str, branch: str, *, token: str = "", proxy_identity: str = ""
) -> None:
    """Fetch one branch into the bare clone. `token` (the entry's github_token)
    authenticates a private remote through the environment, never the URL;
    `proxy_identity` (its git_proxy_identity) names it to an operator's git proxy."""
    await _git(
        git_dir,
        "fetch",
        "--prune",
        remote,
        f"+refs/heads/{branch}:refs/heads/{branch}",
        timeout_s=settings.code_git_fetch_timeout_s,
        remote=remote,
        token=token,
        proxy_identity=proxy_identity,
    )


async def fetch_many(
    git_dir: str, remote: str, branches: list[str], *, token: str = "", proxy_identity: str = ""
) -> None:
    """Fetch several configured branches of one mirror in ONE negotiation, rather than
    each configured entry running its own `fetch` of its own branch every pass. Same
    refspecs and `--prune` as `fetch`, one per branch."""
    wanted = sorted({b for b in branches if b})
    if not wanted:
        return
    await _git(
        git_dir,
        "fetch",
        "--prune",
        remote,
        *(f"+refs/heads/{b}:refs/heads/{b}" for b in wanted),
        timeout_s=settings.code_git_fetch_timeout_s,
        remote=remote,
        token=token,
        proxy_identity=proxy_identity,
    )


# ---- every branch the ledger's merges land on ------------------------------
# The configured branch is one of many a PR merges into: the release branches (`25.8`,
# `26.3`, …) and the backport bot's staging branches (`backport/26.3/118740`, the base
# of a `Cherry pick #N to 26.3` PR). A merge commit on a branch the mirror does not
# fetch is unknown to every reader that diffs it (most of them on `backport/*`). The
# globs below name which remote branches the mirror carries
# besides the configured ones; the refs are never pruned, so a branch upstream deletes
# keeps its merges reachable here.


def branch_globs(raw: str) -> tuple[str, ...]:
    """The comma-separated glob list of `code_git_extra_branches`."""
    return tuple(g.strip() for g in (raw or "").split(",") if g.strip())


def match_branches(names: list[str], globs: tuple[str, ...]) -> list[str]:
    """The branch names (short, no `refs/heads/`) any glob matches — fnmatch
    with `[..]` classes and `*` across `/`, case-sensitive; sorted, unique."""
    if not globs:
        return []
    out = {n for n in names if n and any(fnmatch.fnmatchcase(n, g) for g in globs)}
    return sorted(out)


def parse_ls_remote_heads(text: str) -> dict[str, str]:
    """Short branch name -> tip sha from `git ls-remote --heads` output."""
    tips: dict[str, str] = {}
    for line in text.splitlines():
        parts = line.split("\t", 1)
        if len(parts) == 2 and parts[1].startswith("refs/heads/"):
            tips[parts[1][len("refs/heads/") :].strip()] = parts[0].strip()
    return tips


async def remote_branches(
    git_dir: str, remote: str, *, token: str = "", proxy_identity: str = ""
) -> dict[str, str]:
    """Every branch the remote advertises with its tip (one `ls-remote
    --heads`; ~1 MB for a repository with 16k heads, 0.3 s)."""
    out = await _git(
        git_dir,
        "ls-remote",
        "--heads",
        remote,
        timeout_s=settings.code_git_timeout_s,
        remote=remote,
        token=token,
        proxy_identity=proxy_identity,
    )
    return parse_ls_remote_heads(out)


async def local_branch_shas(git_dir: str) -> dict[str, str]:
    """Short name -> tip sha of the clone's `refs/heads/*`."""
    out = await _git(
        git_dir, "for-each-ref", "--format=%(refname:short) %(objectname)", "refs/heads/"
    )
    tips: dict[str, str] = {}
    for ln in out.splitlines():
        parts = ln.split()
        if len(parts) == 2:
            tips[parts[0]] = parts[1]
    return tips


def branches_to_fetch(
    remote: dict[str, str], local: dict[str, str], globs: tuple[str, ...], *, skip: str = ""
) -> list[str]:
    """The glob-matched remote branches whose tip the clone does not hold
    under the same name — on a warm mirror a handful, so the per-pass fetch
    negotiates a few refs, not 6.5k (22 s measured for the full list)."""
    names = match_branches(list(remote), globs)
    return [b for b in names if b != skip and local.get(b) != remote[b]]


async def fetch_branches(
    git_dir: str, remote: str, branches: list[str], *, token: str = "", proxy_identity: str = ""
) -> int:
    """Fetch `branches` into the bare clone under their own names, in one
    `git fetch --stdin` (thousands of refspecs never touch argv), WITHOUT
    `--prune`: a staging branch the bot deletes keeps its merge commit
    reachable. Returns the number of refspecs sent; no-op on an empty list."""
    names = [b for b in dict.fromkeys(branches) if b and not b.startswith("-")]
    if not names:
        return 0
    refspecs = "".join(f"+refs/heads/{b}:refs/heads/{b}\n" for b in names).encode()
    await _git(
        git_dir,
        "fetch",
        "--stdin",
        remote,
        timeout_s=settings.code_git_fetch_timeout_s,
        remote=remote,
        token=token,
        proxy_identity=proxy_identity,
        stdin=refspecs,
    )
    return len(names)


MERGE_REF_PREFIX = "refs/loom/merges/"


async def fetch_shas(
    git_dir: str, remote: str, shas: list[str], *, token: str = "", proxy_identity: str = ""
) -> int:
    """Fetch commits by sha and pin each under `refs/loom/merges/<sha>`. The backport
    bot's cherry-pick step merges into a staging branch it then rebases, so the merge
    commit the ledger recorded is reachable from no branch upstream; GitHub still serves
    it by sha (40 in 8.5 s measured), and the pin keeps `git gc` from dropping it.
    Returns the number of shas requested; 0 on an empty list."""
    wanted = [x for x in dict.fromkeys(s.strip().lower() for s in shas) if _SHA40.fullmatch(x)]
    if not wanted:
        return 0
    refspecs = "".join(f"{x}:{MERGE_REF_PREFIX}{x}\n" for x in wanted).encode()
    await _git(
        git_dir,
        "fetch",
        "--stdin",
        remote,
        timeout_s=settings.code_git_fetch_timeout_s,
        remote=remote,
        token=token,
        proxy_identity=proxy_identity,
        stdin=refspecs,
    )
    return len(wanted)


# ---- the heads of open pull requests ---------------------------------------
# GitHub publishes every pull request's head commit under `refs/pull/N/head`. Without
# it, a reader given an open PR (its head sha, its diff against the branch) falls back
# to the merge commit or answers `unknown`. Fetching ALL of them is not an option: a
# large repository has tens of thousands of such refs — many minutes and gigabytes of
# fetched packs, then every one of those refs to negotiate on every fetch. The readers
# want only the open PRs' heads. The mirror carries the heads of the PRs the ledger
# (`code_gh_items`) holds
# OPEN, refetched when upstream's tip moved, never pruned — a closed PR's head stays
# until `gc`.

PULL_HEAD_PREFIX = "refs/pull/"
_PULL_HEAD_RE = re.compile(r"^refs/pull/(\d+)/head$")


def pull_head_ref(pr_number: int) -> str:
    return f"{PULL_HEAD_PREFIX}{int(pr_number)}/head"


def parse_ls_remote_pull_heads(text: str) -> dict[int, str]:
    """`git ls-remote <remote> 'refs/pull/*/head'` → PR number → tip sha."""
    tips: dict[int, str] = {}
    for ln in text.splitlines():
        parts = ln.split("\t")
        if len(parts) != 2:
            continue
        m = _PULL_HEAD_RE.match(parts[1].strip())
        if m:
            tips[int(m.group(1))] = parts[0].strip()
    return tips


async def remote_pull_heads(
    git_dir: str, remote: str, *, token: str = "", proxy_identity: str = ""
) -> dict[int, str]:
    """Every PR head upstream: PR number → tip sha. One `ls-remote` (5.5 MB / 87,904
    refs in ~1 s on ClickHouse/ClickHouse)."""
    out = await _git(
        git_dir,
        "ls-remote",
        remote,
        f"{PULL_HEAD_PREFIX}*/head",
        timeout_s=60.0,
        remote=remote,
        token=token,
        proxy_identity=proxy_identity,
    )
    return parse_ls_remote_pull_heads(out)


async def local_pull_heads(git_dir: str) -> dict[int, str]:
    """PR number → tip sha of the clone's `refs/pull/*/head`."""
    out = await _git(git_dir, "for-each-ref", "--format=%(objectname) %(refname)", PULL_HEAD_PREFIX)
    tips: dict[int, str] = {}
    for ln in out.splitlines():
        parts = ln.split()
        if len(parts) == 2:
            m = _PULL_HEAD_RE.match(parts[1])
            if m:
                tips[int(m.group(1))] = parts[0]
    return tips


def pull_heads_to_fetch(
    open_prs: list[int], remote: dict[int, str], local: dict[int, str], *, limit: int
) -> list[int]:
    """The open PRs whose upstream head the clone does not hold under
    `refs/pull/N/head`, in the caller's order (newest activity first), at
    most `limit`. A PR upstream no longer lists is skipped (closed since the
    ledger row); one whose tip the clone already has is skipped."""
    out: list[int] = []
    for n in dict.fromkeys(int(x) for x in open_prs if int(x) > 0):
        tip = remote.get(n)
        if tip and local.get(n) != tip:
            out.append(n)
            if len(out) >= max(1, limit):
                break
    return out


async def fetch_pull_heads(
    git_dir: str, remote: str, numbers: list[int], *, token: str = "", proxy_identity: str = ""
) -> int:
    """Fetch `refs/pull/N/head` for each PR number into the clone under the
    same ref, one `git fetch --stdin`, no `--prune`. Returns the number of
    refspecs sent; 0 on an empty list."""
    wanted = [n for n in dict.fromkeys(int(x) for x in numbers) if n > 0]
    if not wanted:
        return 0
    refspecs = "".join(f"+{pull_head_ref(n)}:{pull_head_ref(n)}\n" for n in wanted).encode()
    await _git(
        git_dir,
        "fetch",
        "--stdin",
        remote,
        timeout_s=settings.code_git_fetch_timeout_s,
        remote=remote,
        token=token,
        proxy_identity=proxy_identity,
        stdin=refspecs,
    )
    return len(wanted)


async def ref_tips(git_dir: str, *refs: str) -> dict[str, str]:
    """Full ref name -> tip sha of the clone's `refs` (`refs/heads/<branch>`,
    `refs/pull/N/head`), read by one git process; a ref the mirror lacks is absent. A
    failed read raises GitError: for-each-ref exits 0 for a missing ref."""
    out = await _git(git_dir, "for-each-ref", "--format=%(refname) %(objectname)", *refs)
    tips = dict(ln.split() for ln in out.splitlines() if len(ln.split()) == 2)
    return {ref: tips[ref] for ref in refs if ref in tips}


def _scope_dir(paths: set[str]) -> str:
    """The narrowest directory that holds every path asked about: a listing scoped to it
    holds every path of `paths` and nothing the caller did not ask for. One directory is
    that directory; several narrow to the part of the tree they share, cut back to a whole
    name so that a partial one (`src/pkg1` beside `src/pkg10`) never excludes a path. ''
    is the repository root, where nothing is shared."""
    dirs = {p.rpartition("/")[0] for p in paths}
    if len(dirs) == 1:
        return dirs.pop()
    split = [d.split("/") if d else [] for d in dirs]
    shared = os.path.commonprefix(split)
    return "/".join(shared)


# Keep pathspecs small enough for a process argument list, including multibyte names.
# not a setting: bounds for the git command line
TREE_PATHSPEC_MAX = 256
TREE_PATHSPEC_BYTES = 64 * 1024


async def tree_blobs_at(
    git_dir: str, rev: str, paths: Sequence[str], *, timeout_s: float | None = None
) -> dict[str, str]:
    """Path -> blob id at `rev` for exactly `paths`, in one `git ls-tree -z` bounded by
    `timeout_s`. A short list of paths fits in literal pathspecs, including root files.
    Longer lists use `-r` scoped to the directory they share. Records not asked about are
    dropped as they are read, so what is held is one entry per path asked. A rev the mirror
    does not hold is a GitError, never an empty map. A path the rev does not hold is absent."""
    if not _is_rev(rev):
        raise GitError(f"not a revision: {rev[:12]!r}")
    wanted = {p for p in paths if p}
    if not wanted:
        return {}
    overhead = len(":(literal)") + 1 + struct.calcsize("P")
    if (
        len(wanted) <= TREE_PATHSPEC_MAX
        and sum(len(os.fsencode(p)) + overhead for p in wanted) <= TREE_PATHSPEC_BYTES
    ):
        listing = ["ls-tree", "-z", "--end-of-options", _rev(rev), "--"]
        # `:(literal)` so a name with a glob character is that file
        listing += [f":(literal){p}" for p in sorted(wanted)]
        out = await _git(git_dir, *listing, timeout_s=timeout_s)
        return _tree_blob_rows(nul_fields(out), wanted)
    scope = _scope_dir(wanted)
    listing = ["ls-tree", "-r", "-z", "--end-of-options", _rev(rev)]
    if scope and len(os.fsencode(scope)) + overhead <= TREE_PATHSPEC_BYTES:
        listing += ["--", f":(literal){scope}"]
    return await _stream_tree_blobs(git_dir, tuple(listing), wanted, timeout_s=timeout_s)


async def _stream_tree_blobs(
    git_dir: str, args: tuple[str, ...], wanted: set[str], *, timeout_s: float | None
) -> dict[str, str]:
    """Keep requested blobs and at most one partial `ls-tree -z` record."""
    blobs: dict[str, str] = {}
    tail = b""

    def take(piece: bytes) -> bool:
        nonlocal tail
        *records, tail = (tail + piece).split(b"\0")
        blobs.update(_tree_blob_rows((r.decode("utf-8", "replace") for r in records), wanted))
        return False

    budget = settings.code_git_timeout_s if timeout_s is None else timeout_s
    try:
        async with asyncio.timeout(budget):
            _stopped, returncode, err = await _read_until(git_dir, args, take, timeout_s=budget)
    except TimeoutError:
        raise GitTimedOut("git ls-tree timed out") from None
    if returncode != 0:
        raise _git_error(returncode, err)
    if tail:
        raise GitError("git ls-tree ended mid-record")
    return blobs


def _tree_blob_rows(records: Iterable[str], wanted: set[str]) -> dict[str, str]:
    blobs: dict[str, str] = {}
    for record in records:
        meta, _, path = record.partition("\t")
        if path not in wanted:
            continue
        fields = meta.split()
        if len(fields) == 3 and fields[1] != "tree":
            blobs[path] = fields[2]
    return blobs


async def merge_base(git_dir: str, a: str, b: str, *, timeout_s: float | None = None) -> str:
    """`git merge-base a b`; '' when the histories are unrelated (a quiet exit 1) or a value
    is no revision. A failed read raises GitError, an exit that names a commit git could not
    read included (exit 1 with stderr on older git), and so does a read that ran past the
    `timeout_s` a caller set: a failure is never read as no merge-base, and a caller that
    set a bound tells a timeout from a failure by type."""
    if not (_is_rev(a) and _is_rev(b)):
        return ""
    try:
        return (
            await _git(git_dir, "merge-base", "--end-of-options", a, b, timeout_s=timeout_s)
        ).strip()
    except GitError as e:
        if e.returncode == 1 and not e.stderr.strip():
            return ""
        raise


async def ahead_behind(
    git_dir: str, a: str, b: str, *, timeout_s: float | None = None
) -> tuple[int, int]:
    """How many commits `a` has that `b` lacks, and the reverse (`rev-list --left-right
    --count a...b`). GitError when git fails or answers anything else."""
    out = await _git(
        git_dir,
        "rev-list",
        "--left-right",
        "--count",
        "--end-of-options",
        f"{_rev(a)}...{_rev(b)}",
        timeout_s=timeout_s,
    )
    try:
        ahead, behind = (int(n) for n in out.split())
    except ValueError:
        raise GitError(f"unreadable rev-list count: {out[:80]!r}") from None
    return ahead, behind


async def diff_name_only(
    git_dir: str,
    base_sha: str,
    head_sha: str,
    *,
    limit: int = 2000,
    timeout_s: float | None = None,
) -> list[str]:
    """Paths the range changes (added, modified, deleted; renames as D+A). `timeout_s`
    defaults to `code_git_timeout_s`."""
    out = await _git(
        git_dir,
        "diff",
        "--name-only",
        "-z",
        "--no-renames",
        "--end-of-options",
        _rev(base_sha),
        _rev(head_sha),
        timeout_s=timeout_s,
    )
    return nul_fields(out)[:limit]


async def missing_commits(
    git_dir: str, shas: list[str], *, timeout_s: float | None = None
) -> list[str]:
    """The shas among `shas` the clone does not hold — one `cat-file
    --batch-check`, read-only, in input order, bounded by `timeout_s`, which defaults to
    `code_git_timeout_s`."""
    wanted = [x for x in dict.fromkeys(s.strip().lower() for s in shas) if _SHA40.fullmatch(x)]
    if not wanted:
        return []
    payload = ("\n".join(wanted) + "\n").encode()
    out = await _git(git_dir, "cat-file", "--batch-check", stdin=payload, timeout_s=timeout_s)
    lines = out.splitlines()
    return [x for i, x in enumerate(wanted) if i >= len(lines) or " missing" in lines[i]]


async def commits_outside(
    git_dir: str, head: str, commits: Sequence[str], *, timeout_s: float | None = None
) -> set[str]:
    """The `commits` the mirror holds that `head` does not contain: rows of a commit the
    head does not name yet. One `rev-list` of them against `head` lists what is reachable
    from them and not from the head, and the commits asked about among that are the answer;
    a settled namespace lists nothing and costs a few ms. `timeout_s` is one deadline for the
    whole check. A commit the mirror does not hold is left out: the fence has no evidence
    either way there, and a clone that pruned history is not a publish. When git cannot say
    (a head the mirror lacks, a timeout) this raises GitError: ancestry that cannot be read
    is unknown, never proof that a commit is outside."""
    wanted = sorted({c for c in commits if _SHA40.fullmatch(c)})
    if not wanted or not _is_rev(head):
        return set()
    started = time.monotonic()
    missing = set(await missing_commits(git_dir, wanted, timeout_s=timeout_s))
    present = [c for c in wanted if c not in missing]
    if not present:
        return set()
    left = None if timeout_s is None else max(timeout_s - (time.monotonic() - started), 0.001)
    payload = ("\n".join(present) + "\n").encode("ascii")
    listed = await _git(
        git_dir,
        "rev-list",
        "--stdin",
        "--end-of-options",
        f"^{_rev(head)}",
        stdin=payload,
        timeout_s=left,
    )
    return set(present) & set(listed.split())


async def branch_tip(git_dir: str, branch: str) -> str:
    """The tip of `refs/heads/<branch>`; '' when the mirror lacks the branch. A failed read
    raises GitError."""
    ref = f"refs/heads/{branch}"
    return (await ref_tips(git_dir, ref)).get(ref, "")


async def head_sha(git_dir: str, branch: str) -> str:
    """The tip of `refs/heads/<branch>`; a missing branch raises GitError (`branch_tip`
    answers '' for it)."""
    return (await _git(git_dir, "rev-parse", f"refs/heads/{branch}")).strip()


async def resolve_commit(git_dir: str, rev: str) -> str:
    """Full sha of `rev` (a sha, abbreviation or ref), or ValueError when the clone does
    not hold it. Read-only: a pinned backfill resolves the commit it was told to index
    instead of the branch tip, so two arms indexed hours apart see one tree even though
    the shared mirror is fetched by the worker in between."""
    try:
        out = (await _git(git_dir, "rev-parse", "--verify", f"{_rev(rev)}^{{commit}}")).strip()
    except Exception as e:
        raise ValueError(f"{rev!r} is not a commit in {git_dir}: {e}") from e
    if not re.fullmatch(r"[0-9a-f]{40}", out):
        raise ValueError(f"{rev!r} did not resolve to a commit sha in {git_dir}: {out!r}")
    return out


async def commits_between(git_dir: str, since_sha: str, until_sha: str, limit: int) -> list[str]:
    """First-parent commit shas after since_sha up to until_sha, OLDEST
    first, capped at limit. Empty since_sha means 'just the tip'. Both are
    object ids (GitError otherwise): they come from stored watermarks."""
    if not since_sha:
        return [until_sha]
    _object_id(since_sha)
    _object_id(until_sha)
    out = await _git(
        git_dir,
        "rev-list",
        "--first-parent",
        "--reverse",
        f"{since_sha}..{until_sha}",
    )
    shas = [ln.strip() for ln in out.splitlines() if ln.strip()]
    return shas[:limit]


async def commit_count_between(git_dir: str, since_sha: str, until_sha: str) -> int:
    """Number of first-parent commits after since_sha up to until_sha — the
    "how far behind is this watermark" gauge. Uncapped (rev-list --count),
    so it is safe for lag display where commits_between's limit would lie.
    Empty since_sha means everything is pending: returns -1 (unknown). Both
    are object ids (GitError otherwise): a stored watermark or a caller's
    commit never reaches git as anything else."""
    if not since_sha or not until_sha:
        return -1
    _object_id(since_sha)
    _object_id(until_sha)
    if since_sha == until_sha:
        return 0
    out = await _git(
        git_dir,
        "rev-list",
        "--count",
        "--first-parent",
        f"{since_sha}..{until_sha}",
    )
    return int(out.strip() or "0")


async def holds_commit(git_dir: str, sha: str, *, timeout_s: float | None = None) -> bool:
    """Whether the mirror holds commit `sha`. False on exit 1, where git found no commit
    by that id: none at all, another kind of object, or one it could not read; GitError
    when git cannot read the mirror (exit 128) or `sha` is no object id."""
    try:
        await _git(
            git_dir,
            "rev-parse",
            "--verify",
            "--quiet",
            f"{_object_id(sha)}^{{commit}}",
            timeout_s=timeout_s,
        )
    except GitError as e:
        if e.returncode == 1:
            return False
        raise
    return True


@dataclass(frozen=True)
class DiffEntry:
    status: str  # A | M | D | T (a rename or copy arrives as D+A or A)
    path: str


async def diff_files(git_dir: str, base_sha: str, head_sha: str) -> list[DiffEntry]:
    out = await _git(
        git_dir,
        "diff",
        "--name-status",
        "-z",
        "--no-renames",
        "--end-of-options",
        _rev(base_sha),
        _rev(head_sha),
    )
    return parse_name_status_z(out)


def name_status_z(out: str) -> list[tuple[str, str, str]]:
    """(status letter, old path, new path) of each `diff --name-status -z` record;
    the two paths are equal unless the record is a rename or copy."""
    fields = out.split("\0")
    records: list[tuple[str, str, str]] = []
    i = 0
    while i < len(fields) and fields[i]:
        status = fields[i][:1]
        if status in ("R", "C"):
            records.append((status, fields[i + 1], fields[i + 2]))
            i += 3
        else:
            records.append((status, fields[i + 1], fields[i + 1]))
            i += 2
    return records


def parse_name_status_z(out: str) -> list[DiffEntry]:
    """`diff --name-status -z` records as entries: a rename is its old path deleted
    and its new one added; a copy only adds the new one."""
    entries: list[DiffEntry] = []
    for status, old, new in name_status_z(out):
        if status == "R":
            entries.append(DiffEntry(status="D", path=old))
        entries.append(DiffEntry(status="A" if status in ("R", "C") else status, path=new))
    return entries


# files on either side of a range past which renames with edits are not looked for
_RENAME_LIMIT = 2000


async def diff_paths_renamed(git_dir: str, base_sha: str, head_sha: str) -> dict[str, str]:
    """old path -> path at `head_sha` for every path the range changed: itself when
    added or modified, the new path when renamed (`-M`), '' when deleted."""
    records = await name_status_renamed(git_dir, base_sha, head_sha)
    return {old: "" if status == "D" else new for status, old, new in records}


async def name_status_renamed(
    git_dir: str, base_sha: str, head_sha: str
) -> list[tuple[str, str, str]]:
    """(status letter, old path, new path) of every path the range changed, renames
    found (`-M`). Past `_RENAME_LIMIT` files on a side git looks for exact renames only,
    so a range that moves a whole tree stays bounded."""
    out = await _git(
        git_dir,
        "diff",
        "--name-status",
        "-z",
        "-M",
        f"-l{_RENAME_LIMIT}",
        "--end-of-options",
        _rev(base_sha),
        _rev(head_sha),
    )
    return name_status_z(out)


# A line kept while it may be a hunk header: `@@ -start,len +start,len @@` fits.
_HUNK_HEADER_BYTES = 96


def hunk_header_lines(line_start: bytes, piece: bytes) -> tuple[list[str], bytes]:
    """(the `@@ ... @@` headers of the lines `piece` ends, the start of the line it leaves
    open): `line_start` is the open line of the piece before. A line is kept only up to
    `_HUNK_HEADER_BYTES` and a header only up to its closing `@@`, so a long line or
    git's function context after the header costs nothing."""
    headers: list[str] = []
    *ended, rest = piece.split(b"\n")
    for part in ended:
        line = (line_start + part)[:_HUNK_HEADER_BYTES]
        line_start = b""
        close = line.find(b" @@", 2)
        if line.startswith(b"@@ ") and close > 0:
            headers.append(line[: close + 3].decode("ascii", "replace"))
    return headers, (line_start + rest)[:_HUNK_HEADER_BYTES]


async def file_hunk_headers(
    git_dir: str, base_sha: str, path: str, head_sha: str, head_path: str, *, max_headers: int
) -> tuple[list[str], bool]:
    """(the `@@ ... @@` hunk headers of the `-U0` diff of `path` at `base_sha` against
    `head_path` at `head_sha`, whether they were cut at `max_headers`): one file's change
    between two commits, renamed or not, as text (`--text`: a file git would call binary
    still gets its hunks), without a diff driver or text conversion. Only the headers are
    kept, so a large rewrite holds no more than its headers."""
    headers: list[str] = []
    line_start = b""

    def take(piece: bytes) -> bool:
        nonlocal line_start
        found, line_start = hunk_header_lines(line_start, piece)
        headers.extend(found)
        return len(headers) > max_headers

    args = (
        "diff",
        "-U0",
        "--text",
        "--no-color",
        "--no-ext-diff",
        "--no-textconv",
        "--end-of-options",
        f"{_rev(base_sha)}:{path}",
        f"{_rev(head_sha)}:{head_path}",
    )
    cut, returncode, err = await _read_until(git_dir, args, take)
    if cut:
        return headers[:max_headers], True
    if returncode != 0:
        raise _git_error(returncode, err)
    return headers, False


async def edits_of(
    git_dir: str, base_sha: str, head_sha: str, path: str, pattern: str | None
) -> list[tuple[str, str]]:
    """(commit, its first parent) of each first-parent commit of `base_sha..head_sha`
    that changed a line of `path` matching `pattern` (`git log -G`; every commit that
    touched `path` without one), oldest first."""
    lines = ["-G", pattern] if pattern else []
    out = await _git(
        git_dir,
        "--literal-pathspecs",
        "log",
        "--first-parent",
        "--reverse",
        "--format=%H %P",
        *lines,
        "--end-of-options",
        f"{_rev(base_sha)}..{_rev(head_sha)}",
        "--",
        path,
    )
    return [(f[0], f[1]) for f in (line.split() for line in out.splitlines()) if len(f) > 1]


async def renamed_from(
    git_dir: str, base_sha: str, head_sha: str, paths: list[str]
) -> dict[str, str]:
    """path at `head_sha` -> its path at `base_sha` for those of `paths` the range
    renamed. Renames are sought only from the files the range deleted to `paths`, so
    a long range stays cheap and needs no rename limit."""
    raw = await _git(
        git_dir,
        "diff",
        "--raw",
        "--no-abbrev",
        "-z",
        "--no-renames",
        "--diff-filter=A",
        "--end-of-options",
        _rev(base_sha),
        _rev(head_sha),
    )
    fields = raw.split("\0")
    # `:000000 <mode> <null id> <id> A`, path: the null id removes the path from an index
    added = {path: meta.split()[2] for meta, path in zip(fields[::2], fields[1::2], strict=False)}
    wanted = added.keys() & set(paths)
    if not wanted:
        return {}
    # The index is `head_sha` less every other added file: a diff of it against
    # `base_sha` holds the deletions and `wanted` as the only additions.
    drop = "".join(f"0 {null}\t{path}\0" for path, null in added.items() if path not in wanted)
    with tempfile.TemporaryDirectory(prefix="loom-renames-") as tmp:
        index = os.path.join(tmp, "index")
        await _git(git_dir, "read-tree", _rev(head_sha), index_file=index)
        if drop:
            await _git(
                git_dir, "update-index", "-z", "--index-info", stdin=drop.encode(), index_file=index
            )
        out = await _git(
            git_dir,
            "diff",
            "--cached",
            "--name-status",
            "-z",
            "-M",
            "-l0",
            "--end-of-options",
            _rev(base_sha),
            index_file=index,
        )
    return {new: old for status, old, new in name_status_z(out) if status == "R" and new in wanted}


async def commit_subject(git_dir: str, sha: str) -> str:
    return (await _git(git_dir, "log", "-1", "--format=%s", _rev(sha))).strip()


async def commit_time(git_dir: str, sha: str) -> int:
    """Committer time as unix seconds."""
    return int((await _git(git_dir, "log", "-1", "--format=%ct", _rev(sha))).strip())


@dataclass(frozen=True)
class CommitRef:
    """A commit that changed a file: its sha, author name and committer time."""

    sha: str
    author: str  # %an
    time: int  # %ct, unix seconds
    rank: int = 0  # its position in a range's first-parent log, 0 = newest


_COMMIT_FORMAT = "%H%x1f%an%x1f%ct"
# not a setting: paths one `git log` names, well under any argument limit
_LOG_PATHS = 500


def _commit_ref(line: str, rank: int = 0) -> CommitRef | None:
    sha, _, rest = line.partition("\x1f")
    author, _, when = rest.partition("\x1f")
    when = when.strip()
    return CommitRef(sha, author, int(when), rank) if sha and when.isdigit() else None


async def last_commit(git_dir: str, sha: str, path: str) -> CommitRef | None:
    """The newest commit reachable from `sha` that changed `path`, named literally; None
    when none did."""
    out = await _git(
        git_dir,
        "--literal-pathspecs",
        "log",
        "-1",
        f"--format={_COMMIT_FORMAT}",
        "--end-of-options",
        _rev(sha),
        "--",
        path,
    )
    return _commit_ref(out.strip())


async def last_commits(
    git_dir: str, base: str, head: str, paths: Sequence[str]
) -> dict[str, CommitRef]:
    """path -> the newest first-parent commit of `base..head` that changed it, its rank
    the number of first-parent steps back from `head`. A rename counts as its old and its
    new path (`--no-renames`), so a moved and a deleted file both find their commit."""
    wanted = sorted(set(paths))
    out: dict[str, CommitRef] = {}
    if not wanted:
        return out
    rng = f"{_object_id(base)}..{_object_id(head)}" if base else _object_id(head)
    ranks = {
        h: i for i, h in enumerate((await run(git_dir, "rev-list", "--first-parent", rng)).split())
    }
    for part in batched(wanted, _LOG_PATHS):
        text = await _git(
            git_dir,
            "--literal-pathspecs",
            "log",
            "--first-parent",
            "--diff-merges=first-parent",
            "--no-renames",
            f"--format=%x1e{_COMMIT_FORMAT}",
            "--name-only",
            "-z",
            rng,
            "--",
            *part,
        )
        # each block: the commit line, a NUL, a newline, then each name NUL-terminated
        for block in text.split("\x1e"):
            head_line, _, names = block.partition("\0")
            ref = _commit_ref(head_line.strip())
            if ref is None:
                continue
            ranked = CommitRef(ref.sha, ref.author, ref.time, ranks.get(ref.sha, 0))
            for name in names.removeprefix("\n").split("\0"):
                if name and name not in out:
                    out[name] = ranked
    return out


async def first_parent_times(git_dir: str, sha: str, limit: int) -> list[tuple[str, int]]:
    """(sha, committer unix seconds) of `sha` and its first-parent ancestors, newest
    first, at most `limit`."""
    out = await run(
        git_dir,
        "log",
        "--first-parent",
        f"--max-count={int(limit)}",
        "--format=%H %ct",
        _object_id(sha),
        "--",
    )
    return [(h, int(t)) for h, t in (line.split() for line in out.splitlines() if line.strip())]


async def commit_meta_many(git_dir: str, shas: list[str]) -> dict[str, tuple[str, int]]:
    """sha → (subject, committer unix seconds) for every sha the clone holds, in one
    `git log --no-walk` rather than two subprocesses per row (870 ms for a page of
    `code.recent_commits` rows). A sha the clone does not hold is simply absent; nothing
    raises for it."""
    wanted = [s for s in shas if re.fullmatch(r"[0-9a-f]{7,40}", s or "")]
    if not wanted:
        return {}
    try:
        out = await _git(git_dir, "log", "--no-walk=unsorted", "--format=%H%x1f%s%x1f%ct", *wanted)
    except GitError:
        # one unknown sha fails the whole call; fall back to per-sha reads for
        # the ones that resolve
        out_map: dict[str, tuple[str, int]] = {}
        for s in wanted:
            try:
                one = await _git(git_dir, "log", "-1", "--format=%H%x1f%s%x1f%ct", s)
            except GitError:
                continue
            for line in one.splitlines():
                parts = line.split("\x1f")
                if len(parts) == 3 and parts[2].strip().isdigit():
                    out_map[parts[0]] = (parts[1], int(parts[2]))
        return out_map
    meta: dict[str, tuple[str, int]] = {}
    for line in out.splitlines():
        parts = line.split("\x1f")
        if len(parts) == 3 and parts[2].strip().isdigit():
            meta[parts[0]] = (parts[1], int(parts[2]))
    # callers hold short or full shas; answer under the spelling they asked with
    for s in wanted:
        if s not in meta:
            full = next((k for k in meta if k.startswith(s)), None)
            if full:
                meta[s] = meta[full]
    return meta


# The bytes of an oversize blob read for the denylist's content rules (binary, a
# generated marker), which look no further.
# not a setting: it must cover denylist._BINARY_PROBE_BYTES and _GENERATED_PROBE_BYTES
OVERSIZE_HEAD_BYTES = 8192
# not a setting: the source bytes one code.read request buffers (its ranges, or a scope
# bundle's files), whether or not an index limits the size of the files it ingests.
SOURCE_BYTES_PER_REQUEST = 8_000_000


class BlobTooLarge(Exception):
    """A file at a commit is larger than the cap its reader set; only its first
    `OVERSIZE_HEAD_BYTES` were read."""

    def __init__(self, path: str, size: int, blob: str, max_bytes: int, head: bytes) -> None:
        super().__init__(f"{path} is {size} bytes; max {max_bytes}")
        self.size = size
        self.blob = blob  # the blob's object id, what `blob_sha` gives for its bytes
        self.head = head


async def show_local_commit_file(
    git_dir: str, commit: str, path: str, max_bytes: int
) -> bytes | None:
    """Read a bounded local blob and establish that its revision is a commit."""
    if len(commit) not in (40, 64) or not _OBJECT_ID.fullmatch(commit) or max_bytes <= 0:
        return None
    env = auth_env() | {"GIT_NO_LAZY_FETCH": "1", "GIT_ALLOW_PROTOCOL": ""}
    return await _capped_blob(git_dir, f"{commit}^{{commit}}", path, max_bytes, env=env)


async def show_file(git_dir: str, sha: str, path: str, max_bytes: int = 0) -> bytes | None:
    """File contents at a commit; None when the path is no file there (absent, a
    directory, a submodule) or `sha` is not a revision. With `max_bytes`, a larger
    file raises BlobTooLarge with its first bytes, the rest unread."""
    if not _is_rev(sha):
        return None
    if max_bytes:
        return await _capped_blob(git_dir, sha, path, max_bytes)
    proc = await asyncio.create_subprocess_exec(
        "git",
        "--git-dir",
        git_dir,
        "cat-file",
        "blob",
        f"{sha}:{path}",
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        env=auth_env(),
    )
    try:
        out, _err = await communicate_or_kill(proc, timeout_s=settings.code_git_timeout_s)
    except TimeoutError:
        raise GitTimedOut(f"git cat-file {path} timed out") from None
    if proc.returncode != 0:
        return None
    return out


async def _rev_parse(git_dir: str, spec: str, env: dict[str, str]) -> str | None:
    """The object `spec` names, or None when there is none; a timeout is an error."""
    proc = await asyncio.create_subprocess_exec(
        "git",
        "--git-dir",
        git_dir,
        "rev-parse",
        "--verify",
        "--quiet",
        spec,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL,
        env=env,
    )
    try:
        out, _err = await communicate_or_kill(proc, timeout_s=settings.code_git_timeout_s)
    except TimeoutError:
        raise GitTimedOut("git rev-parse timed out") from None
    return out.decode("utf-8", "replace").strip() if proc.returncode == 0 else None


async def _capped_blob(
    git_dir: str, sha: str, path: str, max_bytes: int, *, env: dict[str, str] | None = None
) -> bytes | None:
    """`show_file` under a cap: one `git cat-file --batch` names the object's type and
    size before its bytes, and the read stops at the cap's verdict."""
    if path.startswith(("./", "../")):  # git's relative syntax, refused in a bare mirror
        return None
    env = auth_env() if env is None else env
    spec = f"{sha}:{path}"
    if "\n" in spec or spec.endswith("\r"):  # --batch reads lines, a CR before LF dropped
        oid = await _rev_parse(git_dir, spec, env)
        if oid is None:
            return None
        spec = oid
    proc = await asyncio.create_subprocess_exec(
        "git",
        *UNQUOTED_PATHS,
        "--git-dir",
        git_dir,
        "cat-file",
        "--batch",
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL,
        env=env,
    )
    assert proc.stdin is not None and proc.stdout is not None
    whole = False  # every byte git writes was read: it exits on its own
    try:
        async with asyncio.timeout(settings.code_git_timeout_s):
            proc.stdin.write(os.fsencode(spec) + b"\n")  # a raw byte as git's argv takes it
            await proc.stdin.drain()
            proc.stdin.close()
            try:
                parts = (await proc.stdout.readline()).split()
            except ValueError:  # a line past the stream limit echoes a long missing spec
                return None
            if not parts:  # git died before it answered: no answer of absence
                raise GitError(f"git cat-file {path}: no reply")
            if len(parts) != 3 or parts[1] != b"blob" or not parts[2].isdigit():
                # a missing reply is the whole output; a directory's tree, however
                # large, is left unread with the process killed
                whole = len(parts) != 3
                return None  # missing (`<spec> missing`, any path), a directory or a submodule
            size = int(parts[2])
            if size > max_bytes:
                head = await proc.stdout.readexactly(min(size, OVERSIZE_HEAD_BYTES))
                raise BlobTooLarge(path, size, parts[0].decode(), max_bytes, head)
            data = await proc.stdout.readexactly(size)
            whole = True
            return data
    except TimeoutError:
        raise GitTimedOut(f"git cat-file {path} timed out") from None
    except (asyncio.IncompleteReadError, BrokenPipeError, ConnectionResetError) as e:
        raise GitError(f"git cat-file {path} failed: {type(e).__name__}") from None
    finally:
        # It may still be writing the bytes past the cap. Once it is killed, what the pipe
        # holds is read out: `wait` waits for the pipe to close, which a paused reader
        # never sees.
        if not whole and proc.returncode is None:
            with contextlib.suppress(ProcessLookupError):
                proc.kill()
        with contextlib.suppress(OSError, asyncio.IncompleteReadError):
            await proc.stdout.read()
        await proc.wait()


async def read_blobs(
    git_dir: str, oids: Sequence[str], *, max_bytes_each: int, max_total: int
) -> dict[str, bytes | None]:
    """Blob bytes by object id through one `git cat-file --batch`: a scope bundle's
    sources by the ids `code_files` recorded. They are content addresses, so no path or
    commit is resolved and the bytes need no re-hash. None for an id that is not a full
    object id (never sent to git) or that git does not hold. The ids are the caller's
    priority order: the first id whose object is not a blob, is over `max_bytes_each` or
    would take the total past `max_total` ends the read, and it and every later id are
    None. A timeout raises GitTimedOut; a broken stream GitError."""
    out: dict[str, bytes | None] = dict.fromkeys(oids)
    wanted = [oid for oid in out if len(oid) in (40, 64) and _OBJECT_ID.fullmatch(oid)]
    if not wanted:
        return out
    proc = await asyncio.create_subprocess_exec(
        "git",
        "--git-dir",
        git_dir,
        "cat-file",
        "--batch",
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL,
        env=auth_env() | {"GIT_NO_LAZY_FETCH": "1", "GIT_ALLOW_PROTOCOL": ""},
    )
    assert proc.stdin is not None and proc.stdout is not None
    stdin, stdout = proc.stdin, proc.stdout
    cut = asyncio.Event()

    async def write() -> None:
        # Beside the reader, not before it: 2,000 ids fill the pipe to git, and git's
        # replies the pipe back, before the last id is written.
        with contextlib.suppress(BrokenPipeError, ConnectionResetError):
            for i, oid in enumerate(wanted, 1):
                if cut.is_set():
                    break
                stdin.write(oid.encode() + b"\n")
                if i % 256 == 0:
                    await stdin.drain()
            await stdin.drain()
            stdin.close()

    writer = asyncio.create_task(write())
    whole = False  # every reply was read: git exits on its own
    spent = 0
    try:
        async with asyncio.timeout(settings.code_git_timeout_s):
            for oid in wanted:
                header = (await stdout.readline()).split()
                if not header:
                    raise GitError("git cat-file --batch: no reply")
                if header[1:] == [b"missing"]:
                    continue
                blob = len(header) == 3 and header[1] == b"blob" and header[2].isdigit()
                size = int(header[2]) if blob else 0
                if not blob or size > max_bytes_each or spent + size > max_total:
                    break
                out[oid] = (await stdout.readexactly(size + 1))[:-1]  # content, then LF
                spent += size
            else:
                whole = True
    except TimeoutError:
        raise GitTimedOut("git cat-file --batch timed out") from None
    except (asyncio.IncompleteReadError, BrokenPipeError, ConnectionResetError) as e:
        raise GitError(f"git cat-file --batch failed: {type(e).__name__}") from None
    finally:
        cut.set()
        if not whole and proc.returncode is None:
            with contextlib.suppress(ProcessLookupError):
                proc.kill()
        await asyncio.gather(writer, return_exceptions=True)
        with contextlib.suppress(OSError, asyncio.IncompleteReadError):
            await stdout.read()
        await proc.wait()
    return out


async def file_at(git_dir: str, sha: str, path: str, max_bytes: int = 0) -> bytes | None:
    """`path` at `sha`; None only when that commit has no such file (a directory or a
    submodule there is none). A mirror git cannot read, or a commit it does not have,
    raises GitError; a file over `max_bytes` raises BlobTooLarge, as `show_file`."""
    data = await show_file(git_dir, sha, path, max_bytes=max_bytes)
    if data is not None:
        return data
    listed = await _git(git_dir, "ls-tree", _rev(sha), "--", path)
    if any(line.split(" ", 2)[1:2] == ["blob"] for line in listed.splitlines()):
        raise GitError(f"git cat-file {path} failed at {sha}")
    return None


def _tree_blobs(out: str) -> dict[str, tuple[str, str]]:
    """path -> (mode, object id) for the blob records of a `-z` `ls-tree -r`: `<mode>
    <type> <object>\t<path>`, whose path `-z` leaves verbatim. A record of another type
    is left out: a gitlink is a submodule's pointer, not a file any read here can read,
    and `blob_ids_at` leaves the same path out of its map."""
    blobs: dict[str, tuple[str, str]] = {}
    for record in nul_fields(out):
        meta, _, path = record.partition("\t")
        fields = meta.split()
        if len(fields) == 3 and fields[1] == "blob" and path:
            blobs[path] = (fields[0], fields[2])
    return blobs


async def _ls_tree_r(git_dir: str, sha: str) -> str:
    """The `-z` `git ls-tree -r` of a commit: metadata only, no blob read."""
    return await _git(
        git_dir,
        "ls-tree",
        "-r",
        "-z",
        "--end-of-options",
        _rev(sha),
        timeout_s=settings.code_git_fetch_timeout_s,
    )


async def ls_tree_blobs(git_dir: str, sha: str) -> dict[str, str]:
    """path -> blob sha for every blob at a commit: one `git ls-tree -r`,
    metadata only (no blob is read). ~30k paths in well under a second on
    the ClickHouse mirror. A path holding a gitlink is not a blob and is absent."""
    blobs = _tree_blobs(await _ls_tree_r(git_dir, sha))
    return {path: oid for path, (_, oid) in blobs.items()}


async def ls_tree_modes(git_dir: str, sha: str) -> dict[str, str]:
    """path -> mode for every blob at a commit, `LINK_MODE` for a symbolic link, whose
    blob holds the link's target: the paths `ls_tree` gives, from one `git ls-tree -r`."""
    blobs = _tree_blobs(await _ls_tree_r(git_dir, sha))
    return {path: mode for path, (mode, _) in blobs.items()}


async def ls_tree(git_dir: str, sha: str, prefixes: tuple[str, ...] = ()) -> list[str]:
    """The blob paths at a commit, optionally filtered to path prefixes. A path holding a
    gitlink is not a file at that commit and is left out, the answer `blob_ids_at` gives
    it: a name alone cannot tell a submodule's pointer from a source file."""
    paths = list(_tree_blobs(await _ls_tree_r(git_dir, sha)))
    if prefixes:
        paths = [p for p in paths if p.startswith(prefixes)]
    return paths


async def blob_paths_at(git_dir: str, sha: str, paths: set[str]) -> set[str]:
    """Exact blob paths present at a pinned revision, with no blob reads. A reply short
    of the request raises GitError: a caller that treats a missing path as proof the
    file is gone must never read a failed read as one."""
    return set((await blob_ids_at(git_dir, (sha,), paths))[sha])


def _batch_paths(paths: Collection[str]) -> list[str]:
    """`paths` a `cat-file` batch line can name, sorted: not one with a line break, nor
    one git reads as relative to its working directory (`./`, `../`), which a bare
    mirror refuses and which no tree holds."""
    return sorted(
        path
        for path in set(paths)
        if "\n" not in path and "\r" not in path and path.split("/", 1)[0] not in (".", "..")
    )


async def blob_ids_at(
    git_dir: str, shas: Sequence[str], paths: set[str]
) -> dict[str, dict[str, str]]:
    """Revision -> {path: blob id} for the exact paths of `paths` that hold a blob at each
    of `shas`: one `cat-file --batch-check` for every pair, no blob read. A path that
    holds none at a revision (absent, a directory, a submodule) is left out of its map,
    as is one the batch input cannot name (`_batch_paths`)."""
    wanted = _batch_paths(paths)
    revisions = [_rev(sha) for sha in dict.fromkeys(shas)]
    pairs = [(revision, path) for revision in revisions for path in wanted]
    found: dict[str, dict[str, str]] = {revision: {} for revision in revisions}
    if not pairs:
        return found
    payload = "".join(f"{revision}:{path}\n" for revision, path in pairs).encode()
    out = await _git(
        git_dir, "cat-file", "--batch-check=%(objecttype) %(objectname)", stdin=payload
    )
    # A name git cannot resolve answers `<name> missing`, path included: split on the
    # newline alone, which no name holds.
    lines = out.split("\n")[:-1]
    if len(lines) != len(pairs):
        raise GitError(f"git cat-file --batch-check answered {len(lines)} of {len(pairs)} names")
    for (revision, path), line in zip(pairs, lines, strict=True):
        kind, _, oid = line.partition(" ")
        if kind == "blob" and oid:
            found[revision][path] = oid
    return found


async def blob_meta_at(
    git_dir: str, rev: str, paths: Collection[str]
) -> dict[str, tuple[str, int]]:
    """path -> (blob id, size) at `rev` for each of `paths` that holds a blob there: one
    `cat-file --batch-check`, no blob read. A path that holds none (absent, a directory,
    a submodule) or that a batch line cannot name (`_batch_paths`) is left out."""
    wanted = _batch_paths(paths)
    if not wanted:
        return {}
    revision = _rev(rev)
    payload = "".join(f"{revision}:{path}\n" for path in wanted).encode()
    out = await _git(
        git_dir,
        "cat-file",
        "--batch-check=%(objecttype) %(objectname) %(objectsize)",
        stdin=payload,
    )
    lines = out.split("\n")[:-1]  # `<name> missing` holds the path: split on the newline
    if len(lines) != len(wanted):
        raise GitError(f"git cat-file --batch-check answered {len(lines)} of {len(wanted)} names")
    found: dict[str, tuple[str, int]] = {}
    for path, line in zip(wanted, lines, strict=True):
        kind, oid, size = (line.split(" ", 2) + ["", ""])[:3]
        if kind == "blob" and oid and size.isdigit():
            found[path] = (oid, int(size))
    return found


async def commit_ids(git_dir: str, revs: Sequence[str]) -> tuple[dict[str, str], set[str]]:
    """(rev -> full sha for each of `revs` (a sha, an abbreviation or a ref) that names one
    commit on the clone, the abbreviations among the rest that match more than one object):
    one `cat-file --batch-check` over each `<rev>^{commit}` and the bare rev, as git peels
    an ambiguous `<rev>^{commit}` to "missing". A rev the clone does not hold and one that
    names no commit are in neither. A clone git cannot read, or a call that times out,
    raises GitError: a failed read is never an unknown rev."""
    wanted = [_rev(r) for r in dict.fromkeys(revs) if "\n" not in r and "\r" not in r]
    if not wanted:
        return {}, set()
    payload = "".join(f"{r}^{{commit}}\n{r}\n" for r in wanted).encode()
    out = await _git(
        git_dir, "cat-file", "--batch-check=%(objecttype) %(objectname)", stdin=payload
    )
    lines = out.split("\n")[:-1]
    if len(lines) != 2 * len(wanted):
        raise GitError(
            f"git cat-file --batch-check answered {len(lines)} of {2 * len(wanted)} names"
        )
    found: dict[str, str] = {}
    ambiguous: set[str] = set()
    for rev, peeled, bare in zip(wanted, lines[::2], lines[1::2], strict=True):
        kind, _, oid = peeled.partition(" ")
        if kind == "commit" and _SHA40.fullmatch(oid):
            found[rev] = oid
        elif bare == f"{rev} ambiguous":
            ambiguous.add(rev)
    return found, ambiguous
