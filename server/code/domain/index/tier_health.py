"""Per-entry tier health: the last outcome of each index tier and the one fix.

Every tier that keeps an entry current (the mirror fetch, the parser ingest, each
compiler tier) records its outcome per entry in `code_index_state` under
`tier_health:<tier>`, so the cron CLI, the supervised workers and every replica read
the same record. The value is the JSON of `TierHealth`. A failure classifies the
error output into a kind, and each kind names the one fix; a success clears it.
Pure: `server.code.app.index.tier_health` writes the row.
"""

from __future__ import annotations

import json
import re
import urllib.parse
from dataclasses import asdict, dataclass
from datetime import UTC, datetime

from server.code.domain.index.compiler_tiers import TIERS as COMPILER_TIER_SPECS
from server.code.domain.index.state import GIT_PROXY_REFUSAL, GIT_PROXY_REFUSED, IndexState
from server.core.datetimes import parse_iso_dt, to_naive_utc
from server.settings import settings

STATE_PREFIX = "tier_health:"
# The compiler tiers by producer; `clang_full` is the weekly C++ full re-index, kept apart
# so a delta pass that finds the tier current does not clear a failed full run.
COMPILER_TIERS: tuple[str, ...] = tuple(t.producer for t in COMPILER_TIER_SPECS)
# The tiers, in the order a status lists them.
TIERS: tuple[str, ...] = ("fetch", "ingest", *COMPILER_TIERS, "clang_full")
# The watermark each tier advances: its lag is that watermark's.
WATERMARK_FOR_TIER: dict[str, str] = {
    "ingest": "git_head",
    **{t.producer: t.watermark_key for t in COMPILER_TIER_SPECS},
    "clang_full": "scip_commit",
}
# Each error kept is cut to this many characters, after redaction.
ERROR_CHARS = 600


def state_key(tier: str) -> str:
    return f"{STATE_PREFIX}{tier}"


@dataclass(frozen=True)
class TierHealth:
    """One tier's last outcome for one entry. `failing_since` and the counters
    describe the current run of failures (for an `unavailable` note, `failing_since`
    is when it was first noted); all are empty once the tier is ok."""

    tier: str
    # ok | failing | unavailable (a dependency the tier cannot fetch on this host:
    # noted, not failing; the next run that builds without one clears it)
    state: str = "ok"
    kind: str = ""
    error: str = ""
    fix: str = ""
    failing_since: str = ""
    last_failed_at: str = ""
    failed_passes: int = 0
    last_ok_at: str = ""

    @property
    def failing(self) -> bool:
        return self.state == "failing"

    def to_json(self) -> str:
        return json.dumps({k: v for k, v in asdict(self).items() if k != "tier"}, sort_keys=True)


def parse(tier: str, raw: str) -> TierHealth | None:
    """The record stored as `raw`, or None when there is none or it does not parse."""
    if not raw:
        return None
    try:
        data = json.loads(raw)
    except ValueError:
        return None
    if not isinstance(data, dict):
        return None
    texts = {
        k: str(data.get(k) or "")
        for k in ("state", "kind", "error", "fix", "failing_since", "last_failed_at", "last_ok_at")
    }
    try:
        failed_passes = int(data.get("failed_passes") or 0)
    except (TypeError, ValueError):
        return None
    return TierHealth(tier=tier, failed_passes=failed_passes, **texts)


def from_state(state: IndexState) -> dict[str, TierHealth]:
    """tier -> record, for every tier with a record in a namespace's state."""
    out: dict[str, TierHealth] = {}
    for tier in TIERS:
        entry = state.get(state_key(tier)) or {}
        health = parse(tier, str(entry.get("value") or ""))
        if health is not None:
            out[tier] = health
    return out


def failed(
    prev: TierHealth | None, tier: str, error: str, now: datetime, *, kind: str = ""
) -> TierHealth:
    """The record after a failed pass: the run of failures goes on from `prev`. Its
    kind is `kind` when given (the tier knows it from what it ran, or reads it from a
    tool's output as printed, where `error` holds it masked), else `error`'s."""
    text = redact(error)
    kind = kind or classify(text)
    kept = text[-ERROR_CHARS:]
    at = _iso(now)
    ongoing = prev if prev is not None and prev.failing else None
    return TierHealth(
        tier=tier,
        state="failing",
        kind=kind,
        error=kept,
        # from the whole output: the cause (an ssh refusal, a private module) and the
        # host it names may sit before the kept tail, which the health problem reads
        fix=fix_for(kind, text),
        failing_since=(ongoing.failing_since if ongoing else "") or at,
        last_failed_at=at,
        failed_passes=(ongoing.failed_passes if ongoing else 0) + 1,
        last_ok_at=prev.last_ok_at if prev else "",
    )


def unavailable(prev: TierHealth | None, tier: str, error: str, now: datetime) -> TierHealth:
    """The record when the run finished but left out what it cannot fetch on this host
    (a Go module whose dependencies are private): a note, not a failure, that keeps
    no count of passes."""
    text = redact(error)
    at = _iso(now)
    ongoing = prev if prev is not None and prev.state == "unavailable" else None
    return TierHealth(
        tier=tier,
        state="unavailable",
        kind="dependency_unavailable",
        error=text[-ERROR_CHARS:],
        fix=fix_for("dependency_unavailable", text),
        failing_since=(ongoing.failing_since if ongoing else "") or at,
        last_failed_at=at,
        last_ok_at=prev.last_ok_at if prev else "",
    )


# Go's words for a module it could not fetch for want of access: a private repository
# (or its proxy's refusal of one), not a module that is broken
_DEPENDENCY_UNAVAILABLE = re.compile(
    r"if this is a private repository|terminal prompts disabled|could not read username"
    r"|: 410 gone",
    re.IGNORECASE,
)


def dependency_unavailable(line: str) -> bool:
    """Whether a module's failure line says a dependency cannot be fetched from here."""
    return bool(_DEPENDENCY_UNAVAILABLE.search(line))


def split_module_failures(lines: list[str]) -> tuple[list[str], list[str]]:
    """The module failure lines that fail the tier, and those whose dependency cannot be
    fetched from here; each sorted, so the same failures read the same every run (the
    harness runs modules in parallel)."""
    broken = sorted(line for line in lines if not dependency_unavailable(line))
    unreachable = sorted(line for line in lines if dependency_unavailable(line))
    return broken, unreachable


def recovered(tier: str, now: datetime) -> TierHealth:
    return TierHealth(tier=tier, state="ok", last_ok_at=_iso(now))


def _iso(now: datetime) -> str:
    return now.astimezone(UTC).isoformat(timespec="seconds")


# --- redaction ---------------------------------------------------------------------

_REDACTIONS: tuple[tuple[re.Pattern[str], str], ...] = (
    # credentials in a URL: https://user:secret@host/...
    (re.compile(r"(\b[a-z][a-z0-9+.-]*://)[^/\s:@]+:[^/\s@]+@", re.IGNORECASE), r"\1***@"),
    (re.compile(r"(\b[a-z][a-z0-9+.-]*://)[^/\s:@]{20,}@", re.IGNORECASE), r"\1***@"),
    # GitHub token shapes
    (re.compile(r"\b(?:gh[pousr]_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,})\b"), "***"),
    # an Authorization header or a bearer value
    (re.compile(r"(authorization:\s*)\S+(?:\s+\S+)?", re.IGNORECASE), r"\1***"),
    (re.compile(r"(bearer\s+)[A-Za-z0-9._~+/=-]{8,}", re.IGNORECASE), r"\1***"),
    # a credential in a URL's query: any parameter whose name ends in one of these
    (
        re.compile(
            r"([?&][\w.-]*(?:token|key|sig|signature|secret|password)=)[^&\s'\"]+",
            re.IGNORECASE,
        ),
        r"\1***",
    ),
)


def redact(text: str) -> str:
    """`text` with the credentials a git or harness message can echo masked."""
    out = str(text or "")
    for pattern, repl in _REDACTIONS:
        out = pattern.sub(repl, out)
    return out.strip()


# --- classification ----------------------------------------------------------------

# ssh's refusal, which names the methods it offered: (publickey), (password,...)
_SSH_REFUSED = re.compile(r"permission denied \([a-z-]+(?:,[a-z-]+)*\)", re.IGNORECASE)

# What a refusal that holds a run says of it (`refusal_held`): the words a held run's
# record is fixed by when it does not carry the refusal's own words.
REFUSAL_HELD = "held until its inputs change"
# A refused file's own line in a record (`error_text` of a `FileRefused`).
_REFUSAL_LINE = re.compile(r"^FileRefused: ", re.MULTILINE)

# The Go harness's line for a module it skipped because it would not build.
_MODULE_FAILED = re.compile(r"go mod download failed|scip-go failed", re.IGNORECASE)

# git's words for a CONNECT a proxy answered with a refusal, in either phrasing of its
# HTTP library. The sandbox proxy refuses a host or port with 403 and a method with 405;
# its 502 (the vetted address did not answer) and 503 (tunnel cap) are network. An
# operator's git proxy also answers 407 to credentials it does not take.
_CONNECT_REFUSED = re.compile(
    r"received http code 40[357] from proxy|connect tunnel failed, response 40[357]\b",
    re.IGNORECASE,
)


def refused_connect_status(text: str) -> str:
    """The status a proxy refused git's CONNECT with, as git's output names it ('403',
    '405' or '407'); '' when the output names no such refusal."""
    found = _CONNECT_REFUSED.search(text or "")
    return "".join(ch for ch in found.group(0) if ch.isdigit()) if found else ""


# First match wins: a missing credential also makes the submodule pin look missing
# ("did not contain <sha>"), so the credential test comes before the pin test.
_KINDS: tuple[tuple[str, re.Pattern[str]], ...] = (
    # A Go module the harness skipped because it would not build: its line ends with the
    # module's own last log line, which can read as any other kind.
    ("module", _MODULE_FAILED),
    # a relative submodule URL: the tier refuses the file transport it resolves to
    ("submodule_url", re.compile(r"transport 'file' not allowed", re.IGNORECASE)),
    # a file the server refused to read (`untrusted_files`): over its cap, a link, not a
    # regular file, or changed while read
    ("file_refused", _REFUSAL_LINE),
    # A full disk also cuts a transfer short ("the remote end hung up"): before network.
    ("disk", re.compile(r"no space left on device|disk quota exceeded", re.IGNORECASE)),
    # the C/C++ harness's CMake configure failed: CMake's own last lines come before
    # its line, and can read as any later kind
    ("cmake", re.compile(r"^>> cmake configure failed$", re.MULTILINE)),
    # Another git process holds a lock file in the entry's checkout (often index.lock).
    # After cmake: a configure step's own git fetch that hits a lock is the build's,
    # not the checkout's. No later kind's pattern matches git's lock message.
    ("git_lock", re.compile(r"unable to create '[^'\n]*\.lock': file exists", re.IGNORECASE)),
    (
        "credential",
        re.compile(
            r"could not read (?:username|password)|authentication failed|terminal prompts disabled"
            r"|invalid username or password"
            rf"|{_SSH_REFUSED.pattern}"
            r"|repository not found|support for password authentication"
            # git's own wording; a download step's 404 in a harness log is not a credential
            r"|unable to access '[^']*': the requested url returned error: 40[134]\b",
            re.IGNORECASE,
        ),
    ),
    (
        "egress",
        re.compile(
            # a proxy's refusal in git's words, the fixed sentence a clone and the add's
            # ls-remote show for one by the operator's git proxy, and Loom's own refusal
            # of a job that cannot go through that proxy
            rf"{_CONNECT_REFUSED.pattern}|{re.escape(GIT_PROXY_REFUSED)}"
            rf"|{re.escape(GIT_PROXY_REFUSAL)}",
            re.IGNORECASE,
        ),
    ),
    # a submodule's pin also reads missing ("did not contain <sha>") when its host could
    # not be reached, so the connection errors come before the pin test
    (
        "network",
        re.compile(
            r"could not resolve host|failed to connect to|connection refused|connection reset"
            r"|network is unreachable|connection timed out|ssl_connect|gnutls_handshake"
            r"|received http code 50[23] from proxy|connect tunnel failed, response 50[23]\b",
            re.IGNORECASE,
        ),
    ),
    (
        "pin_missing",
        re.compile(
            r"did not contain [0-9a-f]{7,64}|not our ref|reference is not a tree"
            r"|unadvertised object|no such remote ref [0-9a-f]{7,64}",
            re.IGNORECASE,
        ),
    ),
    # a hang-up alone: a refused unadvertised object prints it too, so after the pin test
    ("network", re.compile(r"the remote end hung up unexpectedly", re.IGNORECASE)),
    (
        "timeout",
        re.compile(
            r"timed out after|exceeded \d+(?:\.\d+)?s|timeouterror|stopped by signal",
            re.IGNORECASE,
        ),
    ),
    # a file this tier's user cannot read or write: git quotes it or cannot add an object;
    # a Python file error is recorded with its path (`error_text`)
    (
        "permission",
        re.compile(
            r"'[^'\n]*': permission denied|insufficient permission for adding an object"
            # Python quotes the path as repr does: '...', "..." or b'...'
            r"|^PermissionError: \[Errno \d+\] [^\n]*: (?:b?'[^'\n]*'|\"[^\"\n]*\")",
            re.IGNORECASE | re.MULTILINE,
        ),
    ),
    ("harness", re.compile(r"^(?:\w+: )?harness exit", re.IGNORECASE | re.MULTILINE)),
)


def is_module_line(line: str) -> bool:
    """The Go harness's `skip <dir>: ... failed: ...` line for a module it could not build."""
    return line.startswith("skip ") and bool(_MODULE_FAILED.search(line))


_FAILED_DIR = re.compile(r"([^\s:]*): (?:go mod download|scip-go) failed")


def failed_dir(line: str) -> str:
    """The module dir of a module line without `skip `: `<dir>: go mod download failed: ...`.
    The harness writes the dir as a token of `A-Za-z0-9._/+@~-` and `%XX` bytes
    (`dir_token`), so it holds no space, colon or line break to end the dir early. A byte
    that is not UTF-8 stays surrogate-escaped, as `os.fsdecode` spells it: the worker lists
    its modules as UTF-8 text, so such a dir is none of them and enters no retry map."""
    found = _FAILED_DIR.match(line)
    if not found:
        return line
    return urllib.parse.unquote(found.group(1), errors="surrogateescape")


def module_failures(text: str) -> list[str]:
    """The module lines in `text`, without `skip `."""
    return [line[5:] for line in text.splitlines() if is_module_line(line)]


def without_module_failures(text: str) -> str:
    """`text` without the module lines: for a run that failed outright, an earlier
    module the harness skipped is not the cause."""
    return "\n".join(line for line in text.splitlines() if not is_module_line(line))


def classify(text: str) -> str:
    """The kind of a tier failure from its error output."""
    for kind, pattern in _KINDS:
        if pattern.search(text or ""):
            return kind
    return "unknown"


_HOST_RE = re.compile(r"\b[a-z][a-z0-9+.-]*://(?:[^/\s@]+@)?([A-Za-z0-9.-]+)(?::\d+)?(/[^\s'\"]*)?")
# git's scp-like ssh remote: git@host:org/repo.git
_SCP_RE = re.compile(r"\b[\w.-]+@([A-Za-z0-9.-]+\.[A-Za-z]+):([^\s'\":][^\s'\"]*)")
# git names a submodule relative to the checkout ("Failed to clone 'contrib/x'") and,
# in other lines, by its absolute path ("into submodule path '/srv/…/contrib/x'").
_SUBMODULE_RE = re.compile(r"(?:submodule path|failed to clone) '([^']+)'", re.IGNORECASE)


def _where(text: str) -> str:
    """'<host>/<repo>' and the submodule path the error names, as far as it names them:
    the first URL with a path wins over a bare host, and a relative submodule path over
    an absolute one."""
    parts: list[str] = []
    urls = [
        (m.group(1), (m.group(2) or "").split("?", 1)[0].rstrip("/:.,;)").removesuffix(".git"))
        for m in _HOST_RE.finditer(text)
    ] + [
        (m.group(1), "/" + m.group(2).rstrip("/:.,;)").removesuffix(".git"))
        for m in _SCP_RE.finditer(text)
    ]
    if urls:
        host, path = next(((h, p) for h, p in urls if p), urls[0])
        parts.append(f"{host}{path}")
    if paths := _SUBMODULE_RE.findall(text):
        path = next((p for p in paths if not p.startswith("/")), paths[0])
        parts.append(f"submodule {path}")
    return ", ".join(parts)


# The checkout's own files the TypeScript tier reads under a fixed cap (`untrusted_files`).
_CHECKOUT_FILE = re.compile(r"/(?:package\.json|yarn\.lock) is \d+ bytes")
_OVER_CAP = re.compile(r" is \d+ bytes; max \d+")


def fix_for(kind: str, text: str, *, name_where: bool = True) -> str:
    """The one fix for a failure of `kind`, naming what the error names; with
    `name_where=False` the same fix without the host, repository or submodule."""
    where = _where(text) if name_where else ""
    at = f" ({where})" if where else ""
    if kind == "credential" and _SSH_REFUSED.search(text):
        return (
            f"The ssh key was refused{at}: give this host's ssh key read access to the "
            "repository, or use its https remote with a token."
        )
    if kind == "credential":
        return (
            f"No credential with access{at}: set LOOM_CODE_GITHUB_TOKEN, or the entry's "
            "github_token, to a token that can read the repository and its submodules. "
            "The token is sent only under the remote's owner (https://host/owner/, case as "
            "written): a submodule elsewhere needs its URL moved under that owner."
        )
    if kind == "submodule_url":
        return (
            "A relative submodule URL resolves to the checkout, which has no remote: give "
            "the submodule in .gitmodules an absolute https URL under the remote's owner."
        )
    if kind == "pin_missing":
        return (
            f"A pinned commit is gone upstream{at}: the submodule's history was rewritten. "
            "Point the pin at a commit that exists, or mirror the submodule."
        )
    if kind == "egress" and GIT_PROXY_REFUSAL in text:
        return (
            "Loom refused the job rather than connect without the operator's git proxy "
            "(LOOM_CODE_GIT_PROXY_URL): the error names what the proxy setup lacks."
        )
    if kind == "egress" and (settings.code_git_proxy_url or GIT_PROXY_REFUSED in text):
        return (
            f"The operator's git proxy (LOOM_CODE_GIT_PROXY_URL) refused the connection{at}. "
            "A 407 means it did not take the identity (the entry's git_proxy_identity, else "
            "LOOM_CODE_GIT_PROXY_IDENTITY) or the token in LOOM_CODE_GIT_PROXY_TOKEN_FILE; "
            "any other answer is the proxy's own rule for that identity and repository."
        )
    if kind == "egress":
        return (
            f"The sandbox's egress proxy refused the host{at}: it connects only to public "
            "addresses on port 443, 22 or the remote's own port."
        )
    if kind == "network":
        return f"The host could not be reached{at}: check DNS, routes and the remote's status."
    if kind == "timeout":
        return (
            "The step exceeded its time limit; the error names the step. That step's "
            "timeout setting raises it, or, for a run under entry-lock, the caller's own "
            "time limit."
        )
    if kind == "unknown" and "cannot read the free space" in text:
        return (
            "The tier could not read the free space of the path the error names: make it "
            "exist and readable by the user the workers run as."
        )
    if kind == "disk" and "LOOM_CODE_MIN_FREE_DISK_GB" in text:
        return (
            "The filesystem the error names is at the reserve LOOM_CODE_MIN_FREE_DISK_GB "
            "keeps: free space on it, or lower the reserve."
        )
    if kind == "disk":
        return "The disk is full: free space under the code-index work directory."
    if kind == "dependency_unavailable":
        return (
            "Go modules the error names require a module this host cannot fetch (a private "
            "repository, often this repository's own through a vanity import path): they "
            "are left out of the compiler tier and the rest is indexed. To index them, set "
            "LOOM_CODE_SCIP_GO_PRIVATE to that module path and give the tier's user a git "
            "credential for its host (a credential helper or ~/.netrc in its HOME). Go "
            "says the same of a required module path or version that is wrong or gone: "
            "check the path first if the module is not private."
        )
    if kind == "file_refused" and "(code_scip_delta_max_nodes)" in text:
        return (
            "The compiler tier's delta holds more JSON values than its cap: raise "
            "LOOM_CODE_SCIP_DELTA_MAX_NODES with LOOM_CODE_SCIP_DELTA_FILE_MAX_MB, within "
            "the memory the sizing in code-index-operations.md gives."
        )
    if kind == "file_refused" and "(code_scip_delta_round_max_nodes)" in text:
        return (
            "One value of the compiler tier's delta (the error names its file entry) holds "
            "more JSON values than a round may: raise LOOM_CODE_SCIP_DELTA_ROUND_MAX_NODES, "
            "within the memory a round costs in code-index-operations.md."
        )
    if kind == "file_refused" and "(a fixed cap, not a setting)" in text:
        return (
            "One value of the compiler tier's delta (the error names its file entry and "
            "the cap) holds more characters than a round may, a cap no setting changes: "
            "the file it indexes is what to split. It recurs every pass until then."
        )
    if kind == "file_refused" and _CHECKOUT_FILE.search(text):
        return (
            "A file of the checkout is larger than the tier reads (the error names it): a "
            "package.json is read up to 1 MiB and a yarn.lock up to 64 MiB, caps no setting "
            "changes. The tier retries when the repository's file is smaller."
        )
    if kind == "file_refused" and "changed while it was read" in text:
        return (
            "A file the tier reads changed while it was read: something was still writing "
            "it. The tier retries next pass; nothing in the repository needs to change."
        )
    if kind == "file_refused" and REFUSAL_HELD in text and not _REFUSAL_LINE.search(text):
        return (
            "The compiler tier refused a delta and holds its run until its inputs change; "
            "this record does not keep which cap it exceeded. Raise "
            "LOOM_CODE_SCIP_DELTA_FILE_MAX_MB with "
            "LOOM_CODE_SCIP_DELTA_MAX_NODES, or LOOM_CODE_SCIP_DELTA_ROUND_MAX_NODES, "
            "within the memory the sizing in code-index-operations.md gives: a raised cap "
            "releases the hold."
        )
    if kind == "file_refused" and not _OVER_CAP.search(text):
        return (
            "The tier refused a file it reads because it is a link or not a regular file "
            "(the error names it and which): the repository's file, or what its job wrote, "
            "is what to change. It recurs every pass until then."
        )
    if kind == "file_refused":
        return (
            "The compiler tier's delta is larger than its cap (the error gives both in "
            "bytes): raise LOOM_CODE_SCIP_DELTA_FILE_MAX_MB (MiB) with "
            "LOOM_CODE_SCIP_DELTA_MAX_NODES, within the memory the sizing in "
            "code-index-operations.md gives."
        )
    if kind == "module":
        return (
            "A Go module did not build: the error names it and why. The rest of the "
            "repository is indexed; every pass runs the module again, and the record "
            "clears once it builds."
        )
    if kind == "cmake":
        return (
            "CMake could not configure the build tree, or the host has no clang: the "
            "lines above `>> cmake configure failed` say which. The tier retries the "
            "run: fix the build, or give the host what the configure needs."
        )
    # A tier's own directories (tier_caches, tier_checkout), matched on each refusal's words:
    # no group change lets the tier in, so the shared-root text below does not apply to them.
    if kind == "permission" and "keeps its cache" in text:
        return (
            "Loom keeps a tier's caches only in directories it made, and writes into no "
            "directory its tier did not create. Remove or move the directory the error "
            "names, or point the tier's cache root elsewhere: LOOM_CODE_SCIP_JVM_CACHE for "
            "the JVM tier, LOOM_CODE_SCIP_GO_MODCACHE for the Go tier."
        )
    if kind == "permission" and "the tier cannot remove it" in text:
        return (
            "The tier made the tree writable and still could not remove the path the error "
            "names: another user owns it, or the host set an attribute on it (chattr +i). "
            "Give the server's user ownership of it, or clear the attribute; the next pass "
            "removes it."
        )
    if kind == "permission" and "a checkout the" in text:
        return (
            "The tier force-checks-out and cleans its checkout on every pass, removing "
            "untracked and ignored files, so it takes over no existing tree it did not "
            "create. Point the entry's scip_checkout_dir at a missing or empty directory, "
            "where Loom clones its own, or remove the named directory. A checkout Loom made "
            "carries its mark and is kept."
        )
    if kind == "permission":
        return (
            "The tier's user cannot read or write a file the error names, often one another user "
            "created under the code repos root: share the root through "
            "LOOM_CODE_REPOS_SHARED_GID and give the group write access to what is there."
        )
    if kind == "git_lock":
        return (
            "Another git process holds a lock file in the checkout or mirror the error "
            "names (often index.lock): let it finish, or delete the lock once no git "
            "process runs there. Start no shell or agent session inside a checkout under "
            "the code repos root: a `git status` there takes the same lock."
        )
    if kind == "harness":
        return "The indexer failed: the error holds the tail of its output."
    return (
        "The error matches no known cause: read it in code.index_status or on the "
        "repository page and fix what it names. The tier retries every pass."
    )


# What each kind says in one phrase, where a status line names the failure.
REASONS: dict[str, str] = {
    "credential": "no credential",
    "pin_missing": "pinned commit gone",
    "submodule_url": "relative submodule URL",
    "egress": "egress refused",
    "network": "host unreachable",
    "timeout": "timed out",
    "disk": "low disk space",
    "git_lock": "git lock held",
    "file_refused": "file refused",
    "permission": "permission denied",
    "cmake": "build configure failed",
    "harness": "indexer failed",
    "module": "module failed to build",
    "dependency_unavailable": "dependency unavailable",
    "unknown": "unclassified error",
}
# Whose fix each kind is, for the fleet gauges: `tenant` for the tenant's own
# submodules, pins or build; `operator` for the host's disk, the operator's egress
# proxy, Loom's own concurrent git and the host's file modes; `shared` where either can
# be the cause (a credential the operator's git proxy holds or the tenant revoked, a
# host one cannot reach, a timeout, an indexer crash, an unclassified error). An
# operator-side cause fails many orgs' entries at once, so shared failures page only
# above the fleet rules' entry and org floors.
OWNER_BY_KIND: dict[str, str] = {
    "submodule_url": "tenant",
    "pin_missing": "tenant",
    "cmake": "tenant",
    "module": "tenant",
    "file_refused": "tenant",
    "dependency_unavailable": "tenant",
    "disk": "operator",
    "egress": "operator",
    "git_lock": "operator",
    "permission": "operator",
    "credential": "shared",
    "network": "shared",
    "timeout": "shared",
    "harness": "shared",
    "unknown": "shared",
}


def fleet_kind(kind: str) -> str:
    """`kind` as the fleet gauges label it: a kind this build does not know (a newer
    build's, during a roll) reads as unknown."""
    return kind if kind in REASONS else "unknown"


def owner(kind: str) -> str:
    return OWNER_BY_KIND[fleet_kind(kind)]


# How much of an error's line a status line shows.
ERROR_LINE_CHARS = 200


def reason(kind: str) -> str:
    """The phrase for a failure of `kind`; a kind a later build adds reads as itself."""
    return REASONS.get(kind or "unknown", kind)


def error_line(kind: str, error: str) -> str:
    """The line of a (redacted) recorded error that says why, its last
    `ERROR_LINE_CHARS` kept: the line the kind's pattern matched (for `cmake`, CMake's
    own error line), else the last line, where git's `fatal:` and the exception sit (also
    for `harness`, whose marker leads the record)."""
    lines = [s.strip() for s in error.splitlines() if s.strip()]
    patterns = [pattern for k, pattern in _KINDS if k == kind]
    at = next((i for i, s in enumerate(lines) if any(p.search(s) for p in patterns)), None)
    if at is not None and kind == "cmake":
        # CMake's own error: `CMake Error: <what>` says it on its line; after `CMake
        # Error at …:` the next line does, unless it is the call stack's heading; the
        # line above the marker when CMake printed none
        error_at = next((i for i in range(at) if lines[i].startswith("CMake Error")), None)
        if error_at is None:
            at = max(at - 1, 0)
        elif (
            lines[error_at].endswith(":")
            and error_at + 1 < at
            and not lines[error_at + 1].startswith("Call Stack")
        ):
            at = error_at + 1
        else:
            at = error_at
    elif kind == "harness":
        at = None  # its marker leads the record; the tool's own output, cause last, follows
    line = lines[-1 if at is None else at] if lines else ""
    # a long line keeps its end, where a tool's message puts the cause
    return line if len(line) <= ERROR_LINE_CHARS else "…" + line[-(ERROR_LINE_CHARS - 1) :]


def severity(
    health: TierHealth,
    lag_commits: int,
    now: datetime,
    *,
    warn_passes: int,
    warn_hours: float,
    error_lag_commits: int,
) -> str:
    """'' while a failing tier may still be transient, `warn` once it has failed
    `warn_passes` passes in a row or for `warn_hours`, `error` when it is also
    `error_lag_commits` or more behind (-1 lag is unknown, never an error)."""
    if not health.failing:
        return ""
    since = parse_iso_dt(health.failing_since)  # drops the +00:00 `_iso` writes: naive UTC
    at = to_naive_utc(now)
    hours = (at - since).total_seconds() / 3600 if since else 0.0
    if health.failed_passes < warn_passes and hours < warn_hours:
        return ""
    return "error" if lag_commits >= error_lag_commits else "warn"
