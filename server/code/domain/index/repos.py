"""Multi-repo configuration for the code plane.

The schema and ops are repo-generic (everything is namespace-keyed); this
module makes the WORKERS generic too. Configure
either:

  * the scalar settings (LOOM_CODE_ORG/NAMESPACE/REPO/GIT_*) — the
    single-repo shape; an empty LOOM_CODE_REPO (the default) configures no scalar
    entry, so a fresh install indexes nothing until a repository is configured; or
  * LOOM_CODE_REPOS_JSON — a JSON array of repo configs; when set it
    REPLACES the scalar config entirely, and an empty array configures no
    operator entry at all (no error, no scalar fallback):

      [{"org": "acme", "namespace": "code-widgets",
        "repo": "acme/widgets",
        "git_dir": "var/code_repos/widgets.git",
        "git_remote": "https://github.com/acme/widgets.git",
        "git_branch": "main",
        "path_prefixes": "src/,lib/",
        "exclude": ["vendor/", "*.generated.go"],
        "include_contrib": false, "ignore_file": ".loomignore",
        "github_token": "", "org_readable": true,
        "git_extra_branches": "release/*",
        "git_proxy_identity": "", "forge": "",
        "classification": "standard", "indexer": "local"}]

Missing per-repo fields fall back to the scalar settings, so a second repo only declares
what differs; an entry that names no `org` or `repo` while the scalar setting is empty
too is skipped (a configuration error, never a guess). `classification: "restricted"`
marks a private repository's index: it forces `org_readable` off, registers the
directory row restricted, and every read of the namespace needs a token that names it
plus a live direct grant. `indexer: "external"` marks an entry another Loom instance
indexes: this deployment starts no git for it (`externally_indexed`). Every worker
iterates ``configured_repos()`` per pass; a failure on one repo never blocks the others
(each is wrapped by the caller).
"""

from __future__ import annotations

import json
import logging
import os
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Any

from server.core.errors import BackendUnavailableError, ValidationError
from server.settings import Settings, settings
from server.settings.catalog import GIT_PROXY_IDENTITY

logger = logging.getLogger("loom.code_index.repos")


@dataclass(frozen=True)
class RepoConfig:
    org: str
    namespace: str
    repo: str  # owner/name (GitHub)
    git_dir: str
    git_remote: str
    git_branch: str
    path_prefixes: tuple[str, ...]
    github_token: str
    # Every authenticated org principal may read this entry (see
    # settings.code_org_readable). Directory row is registered public too.
    org_readable: bool = False
    # Working tree the compiler tier (scip-clang / scip-python) indexes for
    # THIS branch. One per entry: two branches cannot share a checkout, but
    # they can and should share the bare clone (`git_dir`).
    scip_checkout_dir: str = ""
    # Which compiler-tier producer indexes this entry's checkout: "clang", "typescript",
    # "go", "python" or "jvm". One per entry, like the checkout. '' reads it from the
    # tree's build manifests (producer_inference), which never infer "jvm": that tier is
    # only named, and fed by uploads (`run_jvm_delta.sh`).
    scip_producer: str = ""
    # Further compiler tiers over the same tree, each in its own checkout
    # (`checkout_for`) so two producers never move one working tree under each other:
    # a Python repository with a TypeScript frontend runs both.
    scip_extra_producers: tuple[str, ...] = ()
    # The scip-typescript projects when the root is not one (no root tsconfig or
    # workspace): directories, each with its own tsconfig or indexed through one the
    # harness writes for its JavaScript. '' = the harness's own inference at the root.
    scip_ts_projects: tuple[str, ...] = ()
    # Namespace whose chunk embeddings may be reused when the exact embedded
    # text already exists there (same org, same model). A release branch
    # shares >90% of its files with master, so pointing it here turns most
    # of a backfill's embedding spend into a lookup.
    embed_reuse_from: str = ""
    # Ingest denylist overrides (code/app/index/denylist.py): globs
    # never indexed for this entry; whether `contrib/` is indexed when the
    # built-in rules are on; the repo-local ignore file honoured at the
    # indexed commit ('' disables).
    exclude: tuple[str, ...] = ()
    # Globs indexed but never described or embedded (tests reached through the test
    # map and the lexical leg rather than the vector leg).
    embed_exclude: tuple[str, ...] = ()
    include_contrib: bool = False
    # Refuse files whose CONTENT says they are generated (Go's `// Code generated … DO
    # NOT EDIT.` header, the `@generated` marker). Off unless the entry says so: a
    # monorepo of protobuf stubs, mocks and ORM clients turns it on; the C++
    # repositories carry two such files.
    exclude_generated: bool = False
    # `contrib/` prefixes indexed despite `include_contrib` being off
    # (`["contrib/weave"]`), so a vendored dependency's definitions bind the caller's
    # call sites inside the one namespace.
    include_contrib_paths: tuple[str, ...] = ()
    # Namespaces this repository's code calls into (a vendored submodule indexed as its
    # own entry); a definition missing here is looked for there, under the caller's own
    # authorization.
    depends_on: tuple[str, ...] = ()
    ignore_file: str = ".loomignore"
    # Globs of the remote branches the shared mirror carries besides `git_branch`
    # (settings.code_git_extra_branches); fetched once per mirror per ingest pass, never
    # pruned. '' = the configured branch only.
    git_extra_branches: str = ""
    # The shared mirror carries `refs/pull/N/head` for the PRs code_gh_items holds open
    # (settings.code_git_fetch_pr_heads); per entry `git_fetch_pr_heads` overrides. One
    # fetch per mirror per ingest pass.
    git_fetch_pr_heads: bool = True
    # "standard" | "restricted". Restricted entries are never org-readable and their
    # directory row is written restricted; the authorization gate consults this field
    # with no I/O, so the private repository stays restricted even if its directory row
    # is lost.
    classification: str = "standard"
    # The repository is public on its host, so its index is joined at once, read-only,
    # by any org principal (join_policy = open and a discoverable directory row). False
    # (the default) registers the row `approval`; a restricted entry is never public.
    public: bool = False
    # "config" = LOOM_CODE_REPOS_JSON / scalar settings, "registry" = a row of
    # loom.code_repos a person added. The ingest worker clones and builds a registry
    # entry's first index itself.
    source: str = "config"
    # Where the classification / join policy came from — "config" (the entry) or
    # "registry" (a maintainer's access row in loom.code_repos, which wins over the
    # entry).
    access_source: str = "config"
    # A registry entry's `row_kind` (migration 089): "page" a branch added from the
    # page, "access" an operator entry's access row, "" a row from before the column.
    row_kind: str = ""
    # The user name this entry's network git presents to an operator's forward proxy
    # (settings.code_git_proxy_url, code/app/index/git_proxy.py), which decides by it
    # what the fetch may reach and with which credential. '' = the deployment's
    # settings.code_git_proxy_identity. Not a secret.
    git_proxy_identity: str = ""
    # `forgejo` when the entry's remote is a Forgejo host: its pull requests are then
    # read from that host's REST API. '' = the host says (GitHub) or has no PR source.
    forge: str = ""
    # Who builds this entry's index: "local" (this deployment's workers clone, fetch and
    # index it) or "external" (another Loom instance ships the index, and this deployment
    # starts no git for the entry).
    indexer: str = "local"

    @property
    def label(self) -> str:
        return f"{self.org}/{self.namespace}"

    @property
    def provider(self) -> str:
        from server.code.domain.index.remote import parse_remote

        for value in (self.git_remote, self.repo):
            if not value:
                continue
            try:
                return parse_remote(value).provider
            except ValueError:
                pass
        return "git"

    @property
    def pr_source(self) -> str:
        """Where the entry's merged-PR history is read from: `github`, `forgejo`, or ''
        for a host with no PR source."""
        if self.forge == "forgejo":
            return "forgejo"
        return "github" if self.provider == "github" else ""

    @property
    def profile(self) -> str:
        from server.code.domain.index.profiles import profile_for_repo

        return profile_for_repo(self.repo).name


def _prefixes(raw: str) -> tuple[str, ...]:
    return tuple(p.strip() for p in raw.split(",") if p.strip())


# The prefix that keeps every path (`str.startswith("")`); `()` would keep none where a
# consumer tests `startswith(prefixes)`.
WHOLE_TREE: tuple[str, ...] = ("",)


# Where a bare clone lives when the configuration names none.
CLONE_ROOT = "var/code_repos"


def derived_git_remote(repo: str) -> str:
    """`owner/name` → its GitHub remote; '' for no repository."""
    slug = repo.strip().strip("/")
    return f"https://github.com/{slug}.git" if slug else ""


def derived_git_dir(repo: str, root: str = CLONE_ROOT, *, fallback: str = "") -> str:
    """`owner/name` → the bare clone `<root>/<name>.git`; '' when neither the repository
    nor `fallback` names one."""
    name = repo.strip().strip("/").rsplit("/", 1)[-1] or fallback
    return os.path.join(root, f"{name}.git") if name else ""


def _scalar_repo(config: Settings) -> RepoConfig:
    """The scalar settings as one entry. The git dir and remote, when unset, are derived
    from `code_repo`; with no repository they stay empty (`configured_repos()` then
    lists no scalar entry)."""
    repo = str(config.code_repo).strip()
    return RepoConfig(
        org=config.code_org,
        namespace=config.code_namespace,
        repo=repo,
        git_dir=config.code_git_dir or derived_git_dir(repo),
        git_remote=config.code_git_remote or derived_git_remote(repo),
        git_branch=config.code_git_branch,
        path_prefixes=_prefixes(config.code_path_prefixes) or WHOLE_TREE,
        github_token=config.code_github_token,
        org_readable=bool(config.code_org_readable),
        public=bool(config.code_repo_public),
        scip_checkout_dir=config.code_scip_checkout_dir,
        git_extra_branches=str(config.code_git_extra_branches),
        git_fetch_pr_heads=bool(config.code_git_fetch_pr_heads),
        exclude=_prefixes(config.code_ingest_exclude),
        embed_exclude=_prefixes(config.code_embed_exclude),
        ignore_file=str(config.code_ingest_ignore_file),
    )


def checkout_for(cfg: RepoConfig, producer: str) -> str:
    """The working tree `producer` indexes for this entry: the entry's checkout for the
    producer it names, a sibling `<checkout>.<producer>` for any other, so two tiers
    never move one tree. An entry that names none keeps its checkout for scip-clang,
    which needs it to be a configured build tree. The dot keeps a sibling from being
    another entry's `checkout-<namespace>`: an entry's namespace has no dots."""
    base = cfg.scip_checkout_dir or settings.code_scip_checkout_dir
    if producer == (cfg.scip_producer or "clang"):
        return base
    return sibling_checkout(base, producer)


def sibling_checkout(base: str, producer: str) -> str:
    """The tree a tier other than the entry's primary one indexes, beside `base`."""
    return f"{base.rstrip('/')}.{producer}"


def default_checkout_dir(scalar_checkout: str, namespace: str) -> str:
    """An operator entry's default checkout: `checkout-<namespace>` beside the scalar
    checkout (code_scip_checkout_dir)."""
    parent = os.path.dirname(scalar_checkout.rstrip("/")) or "."
    return os.path.join(parent, f"checkout-{namespace}")


def _default_checkout_dir(base: RepoConfig, ns: str) -> str:
    """The scalar checkout for the scalar namespace; default_checkout_dir for every
    other entry."""
    if ns == base.namespace:
        return base.scip_checkout_dir
    return default_checkout_dir(base.scip_checkout_dir, ns)


# A configuration error is a STATE, not an event. Every code worker calls
# configured_repos() once a pass, and the observability probe calls it once an export,
# so logging every occurrence repeats the same ERROR line hundreds of times an hour — a
# log stream that says nothing new and a dashboard that cannot tell "still broken" from
# "broken again". Each distinct condition is logged once per process; the set of
# conditions currently holding is read by the `loom.code.repos_config_errors` gauge
# (server/observability/metrics_gauges.py).
_config_errors: dict[str, str] = {}
_config_errors_logged: set[str] = set()
_config_evaluated = False


def _publish_config_errors(errors: dict[str, str]) -> None:
    global _config_evaluated
    for key, msg in errors.items():
        if key in _config_errors_logged:
            logger.debug("%s (still holding)", msg)
            continue
        _config_errors_logged.add(key)
        logger.error(
            "%s — logged once per process; the loom.code.repos_config_errors "
            "gauge carries the state",
            msg,
        )
    _config_errors.clear()
    _config_errors.update(errors)
    _config_evaluated = True


def config_errors_for(namespace: str) -> list[str]:
    """Why this process could not use the entry for `namespace`, as of its last
    `configured_repos()` call."""
    out = []
    for key, msg in _config_errors.items():
        kind, _, ns = key.partition(":")  # per-entry keys end in the namespace
        if ns == namespace and kind != "entry":  # `entry:<i>` is an index, not a name
            out.append(msg)
    return out


def config_error_count() -> int | None:
    """Entries of LOOM_CODE_REPOS_JSON this process could not use as of its
    last `configured_repos()` call; None before the first call (no
    observation, not 0)."""
    return len(_config_errors) if _config_evaluated else None


# The self-service registry's entries as last read from loom.code_repos
# (`repo_registry.refresh_db_repos` replaces the snapshot); empty until the first read.
_registry_repos: list[RepoConfig] = []


def registry_repos() -> list[RepoConfig]:
    """The registry snapshot (no I/O); empty while self-service is off. Raw: it holds
    operator entries' access rows and is not gated on the first read, so a list of
    configured entries is `configured_repos()` (`test_repo_snapshot_contract.py`
    pins this one's callers)."""
    return list(_registry_repos) if settings.code_self_service_enabled else []


_registry_namespaces: frozenset[tuple[str, str]] = frozenset()
# Namespaces the page owns (`set_registry_repos`): a branch a member added, active or
# removed, and an operator entry a maintainer retired (`repo_registry.retire_operator_entry`).
_page_namespaces: frozenset[tuple[str, str]] = frozenset()
# A read of loom.code_repos has reached the snapshot since the process started.
_registry_loaded = False


def registry_unread() -> bool:
    """Self-service is on and loom.code_repos has not reached the snapshot since the
    process started (no I/O)."""
    return settings.code_self_service_enabled and not _registry_loaded


def registry_namespaces() -> frozenset[tuple[str, str]]:
    """(org, namespace) of every registry entry (no I/O); empty while self-service is off."""
    return _registry_namespaces if settings.code_self_service_enabled else frozenset()


def set_registry_repos(entries: list[RepoConfig], page: frozenset[tuple[str, str]]) -> None:
    """Replace the registry snapshot with a fresh read: the active entries, and the
    (org, namespace) of every page row, removed ones too: a branch a member added, or an
    operator entry a maintainer retired."""
    global _registry_repos, _registry_namespaces, _page_namespaces, _registry_loaded
    _registry_repos = list(entries)
    # An access row is not a branch (`_with_registry`).
    _registry_namespaces = frozenset(
        (c.org, c.namespace) for c in _registry_repos if c.row_kind != "access"
    )
    _page_namespaces = page
    _registry_loaded = True  # last: no reader sees a first read before all of it


def page_namespaces() -> frozenset[tuple[str, str]]:
    """(org, namespace) of every branch added from the page, removed ones too, and of every
    operator entry retired there (no I/O); empty while self-service is off."""
    return _page_namespaces if settings.code_self_service_enabled else frozenset()


# The operator entries skipped for a member's namespace, logged once each per process.
_skipped_logged: set[str] = set()


def reset_for_tests() -> None:
    """No registry read yet, an empty snapshot, and each skipped entry logged again."""
    global _registry_repos, _registry_namespaces, _page_namespaces, _registry_loaded
    _registry_repos, _registry_namespaces, _page_namespaces = [], frozenset(), frozenset()
    _registry_loaded = False
    _skipped_logged.clear()


class RegistryUnread(BackendUnavailableError):
    """The self-service registry has not been read since the process started: which
    operator entries a member's namespace skips is not known yet."""


def configured_repos() -> list[RepoConfig]:
    """The repo list every code worker and op reads: the operator's entries, then the
    self-service registry's. RegistryUnread while self-service is on and the registry
    has never been read, since an operator entry for a namespace added from the page
    would be listed and its repository read, fetched or indexed there. Invalid JSON
    degrades to the scalar single-repo config with a loud log (a typo must not
    silently stop all indexing) — loud once, then a gauge."""
    require_registry_read()
    return _configured_entries()


def known_repo_count() -> int:
    """How many entries this process knows it indexes itself (no store read; a `realpath`
    and a stat of each entry's clone dir): the operator's, and the self-service
    registry's once it is read, without the ones another Loom instance indexes. Zero
    means no repository job is owed (`sandbox.job_owed`)."""
    entries = _operator_entries() if registry_unread() else configured_repos()
    return sum(1 for c in entries if not externally_indexed(c))


def require_registry_read() -> None:
    """RegistryUnread while self-service is on and the registry has never been read."""
    if registry_unread():
        raise RegistryUnread("the self-service repository registry is not read yet; retry")


def default_code_namespace(org: str) -> str:
    """The deployment's code namespace (`code_namespace`), the default of a code call
    in `org` that names none. ValidationError when a member added that namespace from
    the page or a maintainer retired it there: its operator entry is skipped
    (`_with_registry`), so the default never lands on the member's branch or on a retired
    index. RegistryUnread while that is not known yet."""
    ns = str(settings.code_namespace)
    if not ns:
        return ""
    require_registry_read()
    if (org, ns) in page_namespaces():
        raise ValidationError(
            f"the default code namespace {org}/{ns} was added or retired on the Repositories "
            "page and is not this deployment's default; name the code namespace to read "
            "(code.repos lists them)",
            code="DEFAULT_NAMESPACE_REFUSED",
        )
    return ns


def operator_orgs() -> set[str]:
    """The orgs the operator's entries name (`LOOM_CODE_REPOS_JSON`, else the scalar
    repository), without the self-service registry's: a cell's configured orgs
    (`server.core.cell`)."""
    return {c.org for c in _operator_entries() if c.org}


def operator_orgs_for(config: Settings) -> set[str]:
    """Configured orgs without changing registry state or the running diagnostics."""
    return {c.org for c in _configured_from_env(config, {}) if c.org}


def config_entries() -> list[RepoConfig]:
    """`configured_repos()` before the registry's first read too, for what decides
    access: a namespace's kind and classification, whether it is a code entry. Until
    that read no operator entry is org-readable and no access row applies: an entry
    carries the classification its configuration gives, so an entry a maintainer
    restricted through an access row reads as its configuration says until then. Never
    for reading, fetching or indexing a repository:
    `tests/unit/test_repo_snapshot_contract.py` pins its callers."""
    return _configured_entries() if registry_unread() else configured_repos()


def config_entry(org: str, namespace: str) -> RepoConfig | None:
    """`config_entries()`' entry for (org, namespace), with the same limits."""
    return next((c for c in config_entries() if (c.org, c.namespace) == (org, namespace)), None)


def _with_registry(env_repos: list[RepoConfig]) -> list[RepoConfig]:
    """The operator's entries first, then the registry's. An entry whose namespace a
    member added from the page, even one removed since, is skipped: that member's
    grants there must not become an operator entry's. So is an entry a maintainer
    retired, which leaves the same removed page row. A registry row for an entry's
    own namespace is a maintainer's ACCESS row: its classification and join policy win
    over the entry's (the entry keeps every other field), so the maintainer's decision
    survives every boot. An access row whose entry is gone is dropped."""
    import dataclasses

    # Unread, a member's namespace is not known yet: no operator entry is org-readable.
    # Read before the rows: the first read sets its flag only after them.
    unread = registry_unread()
    entries = registry_repos()
    rows = {(c.org, c.namespace): c for c in entries}
    # A page row counts on its own: a thread reader (`mirror_status`) can see a later
    # read's rows before its page set.
    taken = page_namespaces() | {k for k, c in rows.items() if c.row_kind == "page"}
    out: list[RepoConfig] = []
    for c in env_repos:
        if (c.org, c.namespace) in taken:
            if c.label not in _skipped_logged:
                _skipped_logged.add(c.label)
                logger.warning(
                    "code repo %s skipped: its namespace was added or retired on the "
                    "Repositories page; remove the entry from the deployment "
                    "configuration, or list it under another namespace",
                    c.label,
                )
            continue
        _skipped_logged.discard(c.label)  # listed: a later skip is logged again
        if unread:
            c = dataclasses.replace(c, org_readable=False)
        access = rows.get((c.org, c.namespace))
        if access is None:
            out.append(c)
            continue
        restricted = access.classification == "restricted"
        out.append(
            dataclasses.replace(
                c,
                classification=access.classification,
                public=access.public and not restricted,
                org_readable=c.org_readable and not restricted,
                access_source="registry",
            )
        )
    seen = {(c.org, c.namespace) for c in out}
    extra = [c for c in entries if (c.org, c.namespace) not in seen and c.row_kind != "access"]
    return out + extra


def _scalar_entries(config: Settings, errors: dict[str, str]) -> list[RepoConfig]:
    """The scalar entry, or none: an empty `code_repo` configures no repository, and a
    repository without its org or namespace is a configuration error, not an entry."""
    base = _scalar_repo(config)
    if not base.repo:
        return []
    missing = [
        k
        for k, v in (("LOOM_CODE_ORG", base.org), ("LOOM_CODE_NAMESPACE", base.namespace))
        if not v
    ]
    if missing:
        errors["scalar"] = (
            f"LOOM_CODE_REPO={base.repo} is set but {' and '.join(missing)} "
            "is empty — the scalar repo entry is not configured"
        )
        return []
    return [base]


class _Held:
    """What a `derived_once` block holds for its task: the operator's entries once they
    are derived, and the configured entries with the registry snapshot they were made
    from. `ended` once the block is over, which a task started inside it may outlive:
    nothing of an ended holder is read (`_block`)."""

    operator: list[RepoConfig] | None = None
    configured: tuple[tuple[Any, ...], list[RepoConfig]] | None = None
    ended = False


_held: ContextVar[_Held | None] = ContextVar("code_repos_held", default=None)


def _block() -> _Held | None:
    """The holder of the `derived_once` block this task is in; None outside one and
    once it has ended."""
    held = _held.get()
    return None if held is None or held.ended else held


@contextmanager
def derived_once() -> Iterator[None]:
    """Within the block, this task derives the operator's entries once. Deriving them
    parses the configuration and takes a `realpath` and a `stat` of every entry's clone
    directory, and a call that asks about each entry or each memory in turn (its gate,
    its classification, its trunk) would pay that each time. A registry snapshot that
    replaces the one the block read is read at the next call, and no task reads what a
    block held once it has ended."""
    if _block() is not None:  # inside another block: that one's entries
        yield
        return
    held = _Held()
    token = _held.set(held)
    try:
        yield
    finally:
        _held.reset(token)
        held.ended = True


def _operator_entries() -> list[RepoConfig]:
    """The operator's entries, without the registry's. Inside a `derived_once` block,
    a copy of the list the block holds."""
    held = _block()
    if held is None or held.operator is None:
        errors: dict[str, str] = {}
        result = _configured_from_env(settings, errors)
        _publish_config_errors(errors)
        if held is None:
            return result
        held.operator = result
    return list(held.operator)


def _configured_entries() -> list[RepoConfig]:
    """The operator's entries, then the registry's (`_with_registry`), with no check
    that the registry is read: `configured_repos` and `config_entries` are its callers.
    A `derived_once` block keeps the list for as long as the registry snapshot is the
    one it was made from: `set_registry_repos` replaces the snapshot's objects, never
    changes them."""
    held = _block()
    if held is None:
        return _with_registry(_operator_entries())
    registry = (
        settings.code_self_service_enabled,
        _registry_loaded,
        _registry_repos,
        _page_namespaces,
    )
    kept = held.configured
    if kept is None or any(a is not b for a, b in zip(kept[0], registry, strict=True)):
        kept = held.configured = (registry, _with_registry(_operator_entries()))
    return list(kept[1])


def _configured_from_env(config: Settings, errors: dict[str, str]) -> list[RepoConfig]:
    """Parse explicit operator settings, collecting diagnostics without publishing them."""
    raw = config.code_repos_json.strip()
    if not raw:
        return _scalar_entries(config, errors)
    try:
        entries = json.loads(raw)
    except Exception:  # noqa: BLE001 — a malformed value falls back below, never fails the config read
        entries = None
    if isinstance(entries, list) and not entries:
        # An empty array names no operator entry: a deployment whose repositories all
        # come from the registry says exactly that. No error, no scalar entry either.
        return []
    if not isinstance(entries, list):
        errors["json"] = (
            "LOOM_CODE_REPOS_JSON is not a JSON array — falling back to the "
            "scalar single-repo config"
        )
        return _scalar_entries(config, errors)
    base = _scalar_repo(config)
    repos: list[RepoConfig] = []
    seen: set[str] = set()
    # A fork and its upstream derive the same clone dir; in one clone each fetch would
    # move the other's branch refs.
    clone_holders: dict[str | tuple[int, int], tuple[str, str]] = {}
    for i, e in enumerate(entries):
        if not isinstance(e, dict) or not e.get("namespace"):
            errors[f"entry:{i}"] = f"code repo entry missing 'namespace', skipped: {e!r}"
            continue
        ns = str(e["namespace"])
        if "." in ns or "/" in ns:
            # a tier's working tree is `<checkout>.<producer>`
            errors[f"namespace:{ns}"] = (
                f"code repo {ns} skipped: a namespace may not contain '.' or '/'"
            )
            continue
        if ns in seen:
            errors[f"duplicate:{ns}"] = f"duplicate code repo namespace {ns} skipped"
            continue
        seen.add(ns)
        org = str(e.get("org") or base.org)
        repo_name = str(e.get("repo") or base.repo)
        if not org or not repo_name:
            field = "org" if not org else "repo"
            errors[f"{field}:{ns}"] = (
                f"code repo {ns} names no '{field}' and LOOM_CODE_{field.upper()} is empty, skipped"
            )
            continue
        classification, org_readable = _entry_reach(e, ns, base, errors)
        git_dir, git_remote = _entry_clone_fields(e, ns, repo_name, base)
        proxy_identity = _entry_git_proxy_identity(e, ns, errors)
        if (indexer := _entry_indexer(e, ns, errors)) is None or proxy_identity is None:
            continue
        # An externally indexed entry holds no clone, but entries on one `git_dir` are
        # read as branches of one repository (`trunk_entry`, the blame siblings): its
        # directory is checked as any entry's.
        if _clone_taken(clone_holders, git_dir, git_remote, ns, errors):
            continue
        repos.append(
            RepoConfig(
                org=org,
                namespace=ns,
                repo=repo_name,
                git_dir=git_dir,
                git_remote=git_remote,
                git_branch=str(e.get("git_branch") or base.git_branch),
                # Prefixes as a JSON list or a comma-separated string, as `exclude` takes
                # them. An entry that names none indexes its whole tree (the denylist
                # governs); the scalar's prefixes belong to the scalar entry alone.
                path_prefixes=_globs(e.get("path_prefixes")) or WHOLE_TREE,
                # The deployment's GitHub token never goes to another forge's host
                github_token=str(
                    e.get("github_token")
                    or ("" if _entry_forge(e) == "forgejo" else base.github_token)
                ),
                org_readable=org_readable,
                classification=classification,
                public=(bool(e["public"]) if "public" in e else base.public)
                and classification != "restricted",
                scip_checkout_dir=str(
                    e.get("scip_checkout_dir") or _default_checkout_dir(base, ns)
                ),
                scip_producer=str(e.get("scip_producer") or base.scip_producer),
                scip_extra_producers=_globs(e.get("scip_extra_producers")),
                scip_ts_projects=_globs(e.get("scip_ts_projects")),
                embed_reuse_from=str(e.get("embed_reuse_from") or ""),
                git_extra_branches=(
                    str(e["git_extra_branches"])
                    if "git_extra_branches" in e
                    else base.git_extra_branches
                ),
                git_fetch_pr_heads=(
                    bool(e["git_fetch_pr_heads"])
                    if "git_fetch_pr_heads" in e
                    else base.git_fetch_pr_heads
                ),
                exclude=_globs(e.get("exclude")) or base.exclude,
                embed_exclude=_globs(e.get("embed_exclude")) or base.embed_exclude,
                include_contrib=bool(e.get("include_contrib", False)),
                exclude_generated=bool(e.get("exclude_generated", False)),
                include_contrib_paths=_globs(e.get("include_contrib_paths")),
                depends_on=tuple(
                    str(x).strip() for x in (e.get("depends_on") or []) if str(x).strip()
                ),
                ignore_file=(str(e["ignore_file"]) if "ignore_file" in e else base.ignore_file),
                git_proxy_identity=proxy_identity,
                forge=_entry_forge(e),
                indexer=indexer,
            )
        )
    if not repos:
        repos = _scalar_entries(config, errors)
    return repos


def _clone_keys(git_dir: str) -> list[str | tuple[int, int]]:
    """The keys one clone dir is held under: its canonical path, and its
    `(st_dev, st_ino)` once it exists, so two spellings of one directory (a case alias
    on a case-insensitive volume, a symlink, a bind mount) share a key. A directory
    that cannot be read keeps the path key alone."""
    keys: list[str | tuple[int, int]] = [os.path.realpath(git_dir)]
    try:
        st = os.stat(git_dir)
    except OSError:
        return keys
    keys.append((st.st_dev, st.st_ino))
    return keys


def _clone_taken(
    holders: dict[str | tuple[int, int], tuple[str, str]],
    git_dir: str,
    git_remote: str,
    ns: str,
    errors: dict[str, str],
) -> bool:
    """Whether an earlier entry holds `git_dir` with another `git_remote` (both after
    `_entry_clone_fields` applies the defaults); records the entry's config error when
    one does. The first entry claims a clone; branches share it by spelling the remote
    the same way. Only this check treats two spellings of a directory as one (the same
    canonical path, or the same directory by identity once it exists); the mirror
    sweep, its lock files and `trunk_entry` compare `git_dir` as written."""
    keys = _clone_keys(git_dir)
    held_remote, held_ns = next((holders[k] for k in keys if k in holders), (git_remote, ns))
    if held_remote == git_remote:
        for k in keys:
            holders.setdefault(k, (held_remote, held_ns))
        return False
    errors[f"git_dir:{ns}"] = (
        f"code repo {ns} skipped: its clone {git_dir} is held by {held_ns} with another "
        "git_remote; use one spelling of the remote, or set a separate git_dir"
    )
    return True


def _entry_clone_fields(
    e: dict[str, Any],
    ns: str,
    repo_name: str,
    base: RepoConfig,
) -> tuple[str, str]:
    """An entry's clone fields never come from another repository. An entry that names
    the scalar's repository (a release branch) inherits its `git_dir` / `git_remote`.
    An entry that names a DIFFERENT repository gets, for each field it does not
    declare, a value derived from `repo`: the remote
    `https://github.com/<owner>/<name>.git` and a bare clone of its own, `<name>.git`
    beside the scalar's (under `CLONE_ROOT` when the scalar has none) — never the
    scalar's clone, which the inherited value would have fetched the wrong project
    into. Returns (git_dir, git_remote)."""
    same_repo = bool(base.repo) and repo_name.strip().lower() == base.repo.strip().lower()
    git_remote = str(e.get("git_remote") or "")
    git_dir = str(e.get("git_dir") or "")
    if same_repo:
        return git_dir or base.git_dir, git_remote or base.git_remote
    if not git_remote:
        git_remote = derived_git_remote(repo_name)
    if not git_dir:
        root = (os.path.dirname(base.git_dir.rstrip("/")) or ".") if base.git_dir else CLONE_ROOT
        git_dir = derived_git_dir(repo_name, root, fallback=ns)
    return git_dir, git_remote


def _entry_forge(e: dict[str, Any]) -> str:
    """An entry's `forge` ('' for GitHub), lowercased."""
    return str(e.get("forge") or "").strip().lower()


def _entry_reach(
    e: dict[str, Any], ns: str, base: RepoConfig, errors: dict[str, str]
) -> tuple[str, bool]:
    """An entry's `(classification, org_readable)`. An unknown classification reads as
    restricted, and a restricted entry is never org-readable; `errors` gets the reason
    when either overrides a value the entry itself gave. `public` is narrowed at the
    call site."""
    classification = str(e.get("classification") or "standard").strip().lower()
    if classification not in ("standard", "restricted"):
        errors[f"classification:{ns}"] = (
            f"code repo {ns}: classification {classification!r} is not "
            "standard|restricted — treated as restricted (fail closed)"
        )
        classification = "restricted"
    org_readable = bool(e["org_readable"]) if "org_readable" in e else base.org_readable
    if classification == "restricted" and org_readable:
        # The config said both: the narrower wins, and the contradiction is a state.
        if "org_readable" in e:
            errors[f"restricted_org_readable:{ns}"] = (
                f"code repo {ns}: classification=restricted overrides org_readable=true"
            )
        org_readable = False
    return classification, org_readable


def _entry_git_proxy_identity(e: dict[str, Any], ns: str, errors: dict[str, str]) -> str | None:
    """An entry's `git_proxy_identity` ('' when it names none), or None with the
    reason in `errors` for a value that is not an identity: the entry is skipped, since
    fetching it under the deployment's default identity would be a guess."""
    raw = e.get("git_proxy_identity")
    if raw is None or raw == "":
        return ""
    if isinstance(raw, str) and GIT_PROXY_IDENTITY.fullmatch(raw):
        return raw
    errors[f"git_proxy_identity:{ns}"] = (
        f"code repo {ns} skipped: git_proxy_identity takes letters, digits and "
        ". _ ~ @ - only, at most 128 characters"
    )
    return None


INDEXER_VALUES: tuple[str, ...] = ("local", "external")


def _entry_indexer(e: dict[str, Any], ns: str, errors: dict[str, str]) -> str | None:
    """An entry's `indexer` (`local` when it names none), or None with the reason in
    `errors` for a value that is neither: the entry is skipped, since indexing it here
    would clone a repository the operator meant another instance to index."""
    indexer = str(e.get("indexer") or "local").strip().lower()
    if indexer in INDEXER_VALUES:
        return indexer
    errors[f"indexer:{ns}"] = f"code repo {ns} skipped: indexer {indexer!r} is not local|external"
    return None


def _globs(raw: Any) -> tuple[str, ...]:
    """`exclude` accepts a JSON list or a comma-separated string."""
    if raw is None:
        return ()
    if isinstance(raw, str):
        return _prefixes(raw)
    if isinstance(raw, list | tuple):
        return tuple(str(p).strip() for p in raw if str(p).strip())
    return ()


def repo_for_namespace(org: str, namespace: str) -> RepoConfig | None:
    for cfg in configured_repos():
        if cfg.org == org and cfg.namespace == namespace:
            return cfg
    return None


# The tail of the mirror gates' answer for an externally indexed entry.
INDEXED_ELSEWHERE = "is indexed by another Loom instance"


def externally_indexed(cfg: Any) -> bool:
    """Whether another Loom instance builds `cfg`'s index: this deployment then starts
    no git for it. False for no entry."""
    return cfg is not None and getattr(cfg, "indexer", "local") == "external"


def local_repos() -> list[RepoConfig]:
    """The configured entries this deployment indexes itself."""
    return [c for c in configured_repos() if not externally_indexed(c)]


# The branch names a repository's trunk entry carries.
TRUNK_BRANCHES: tuple[str, ...] = ("master", "main")


def trunk_entry(cfg: RepoConfig, entries: Iterable[RepoConfig]) -> RepoConfig | None:
    """The trunk entry (`master` / `main`) on `cfg`'s mirror (same org, same bare clone),
    for a release-branch entry; None when `cfg` is itself a trunk or no trunk of its
    repository is configured. Two trunks on one mirror: the first by namespace."""
    if cfg.git_branch in TRUNK_BRANCHES:
        return None
    trunks = [
        c
        for c in entries
        if c.org == cfg.org
        and c.git_dir == cfg.git_dir
        and c.namespace != cfg.namespace
        and c.git_branch in TRUNK_BRANCHES
    ]
    return min(trunks, key=lambda c: c.namespace, default=None)


def _trunk_rank(branch: str) -> tuple[int, Any]:
    """The Repositories page's branch order (`branchOrder`,
    frontend/src/lib/repositoryCard.ts): master/main, then release branches
    newest first, then the rest by name."""
    import re as _re

    if branch in TRUNK_BRANCHES:
        return (0, ())
    if branch[:1].isdigit():
        parts = tuple(-int(p) for p in _re.findall(r"\d+", branch))
        return (1, parts)
    return (2, branch)


def repo_members(
    org: str, repo: str, entries: Iterable[RepoConfig] | None = None
) -> list[RepoConfig]:
    """Every configured entry of `org` whose `repo` is `repo` as written, in the
    Repositories page's branch order: the trunk first, then the release branches newest
    first, then the rest by name. The first is the repository's trunk, whose namespace
    holds its documents, so every branch reads the same docs under the repository's own
    access rules. An entry that fetches the repository from another remote (a fork) is
    one of them. `entries` is one snapshot to read, default the configured entries."""
    return sorted(
        (
            c
            for c in (configured_repos() if entries is None else entries)
            if c.org == org and c.repo == repo
        ),
        key=lambda c: (_trunk_rank(str(c.git_branch or "")), c.namespace),
    )
