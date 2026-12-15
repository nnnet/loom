"""code.repo.add / code.repo.add_branch — a person adds a repository index.

The operator's LOOM_CODE_REPOS_JSON keeps working; these write the same entry as a row of
loom.code_repos, register the directory row (kind code, the join rule chosen, visibility
private), make the caller (a delegated token: the account that created it) the first
maintainer, and leave the ingest worker to clone and build the first index a slice per
pass (code/app/index/bootstrap.py).

Refusals are sentences a person can act on, never a 500: bad names, a Git remote that
will not answer with the credential given, a branch that does not exist, a namespace already
taken, an org past its quota.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Mapping
from dataclasses import replace
from datetime import UTC, datetime
from typing import Any

from server.auth import authz
from server.auth.context import current_auth, current_caller
from server.auth.grant_claims import (
    NotClaimed,
    account_change,
    admins_change,
    to_its_end_within_claims,
)
from server.auth.jwt import AuthInfo
from server.code.api.models_repos import (
    CodeRepoAddBranchInput,
    CodeRepoAddInput,
    CodeRepoAddOutput,
    CodeRepoRemoteBranchesOutput,
    CodeRepoRemoveAllInput,
    CodeRepoRemoveAllOutput,
    CodeRepoRemoveInput,
    CodeRepoRemoveOutput,
    CodeRepoRemoveRefused,
    CodeRepoSetAccessOutput,
    CodeRepoSetDocumentsInput,
    CodeRepoSetDocumentsOutput,
    CodeRepoSetSourceOutput,
)
from server.code.app.common import require_code_intel
from server.code.app.index import repo_registry as reg
from server.code.app.index.bootstrap import awaits_first_index, restrict_entry
from server.code.domain.anchor_globs import GlobSyntax, compile_glob
from server.code.domain.index import repo_documents as docs
from server.code.domain.index import repos as code_repos
from server.code.domain.index.remote import repo_key
from server.code.domain.index.repos import registry_repos
from server.core import org_quota, write_deadline
from server.core.ch import own_write_reads, sequential_reads
from server.core.errors import (
    AuthInsufficientError,
    BackendUnavailableError,
    GrantBusyError,
    LegalHoldError,
    LoomServerError,
    RepoQuotaError,
    RequestDeadlineError,
    ValidationError,
    caller_text,
)
from server.observability import degradations
from server.operations.base import Role
from server.settings import settings

logger = logging.getLogger(__name__)


def _require_self_service() -> None:
    if not settings.code_self_service_enabled:
        raise ValidationError(
            "adding repositories from the page is off on this deployment "
            "(LOOM_CODE_SELF_SERVICE_ENABLED); ask the operator",
            code="SELF_SERVICE_OFF",
        )


def _is_platform_admin(auth: AuthInfo | None) -> bool:
    """Whether the caller is a platform admin, for the two rules below: a token that
    wields the role (`AuthorizationClaims.wielded_roles`). A call without a principal
    counts only where auth is off: no transport then asks for a token, so there is
    no caller to refuse. Where auth is on such a call is no platform admin's."""
    if auth is None:
        return not settings.auth_actually_required()
    return auth.has_role(Role.PLATFORM_ADMIN)


def _require_platform_admin() -> None:
    """With LOOM_CODE_SELF_SERVICE_PLATFORM_ADMIN_ONLY, only a platform admin
    (`_is_platform_admin`) starts a remote job or adds an index."""
    if not settings.code_self_service_platform_admin_only:
        return
    auth = current_auth()
    if not _is_platform_admin(auth):
        message = (
            "only platform admins add repositories or branches on this deployment "
            "(LOOM_CODE_SELF_SERVICE_PLATFORM_ADMIN_ONLY); ask the operator"
        )
        raise AuthInsufficientError(
            authz.unwielded_note(message, authz.wielding_admits(auth), auth)
        )


async def _require_sandbox() -> None:
    """A repository someone adds from the page gets compiler tiers that run its
    own build code, and its clone talks to a host they chose: both need the
    repository-job sandbox (code/app/index/sandbox.py), so without it the add
    is refused. LOOM_CODE_SELF_SERVICE_GIT_UNSANDBOXED admits it instead: the
    entry's git jobs then run as plain processes and it gets no compiler tier
    (`compiler_tier.unsandboxed_skip`). The first call probes (runs a job), so
    off the event loop, with the setting on too: the remote job that follows
    asks the same probe on the loop."""
    from server.code.app.index.sandbox import sandbox_available

    if not await asyncio.to_thread(sandbox_available):
        if settings.code_self_service_git_unsandboxed:
            return
        message = (
            "adding repositories or branches from the page needs the repository-job "
            "sandbox, which this deployment cannot run (`loom doctor` says why); ask the "
            "operator"
        )
        # With the sandbox required, operator entries are skipped too.
        if not settings.code_sandbox_required:
            message += ", who can list the repository in LOOM_CODE_REPOS_JSON instead"
        raise ValidationError(message, code="SANDBOX_UNAVAILABLE")


def _require_reachable(git_remote: str) -> None:
    """Before any remote job: a remote this host's repository jobs cannot reach (an ssh
    remote under the macOS sandbox) is refused with the reason, not with git's words
    after ssh failed."""
    from server.code.app.index.sandbox import remote_refusal

    if refusal := remote_refusal(git_remote):
        raise ValidationError(refusal, code="REMOTE_REFUSED")


def _require_same_org(org: str) -> None:
    from server.auth.authz import may_act_in_org

    auth = current_auth()
    if auth is not None and not may_act_in_org(auth, org):
        raise AuthInsufficientError(f"principal cannot act in org {org!r}")


def _require_git_proxy_admin(identity: str, refusal: str) -> None:
    """A git proxy identity decides whose credential the operator's proxy fetches a
    repository with, so only a platform admin (`_is_platform_admin`) attaches one to an
    index or reads a remote under one, whatever LOOM_CODE_SELF_SERVICE_PLATFORM_ADMIN_ONLY
    says. Anyone else is refused with `refusal`, before any remote job."""
    auth = current_auth()
    if identity and not _is_platform_admin(auth):
        raise AuthInsufficientError(
            authz.unwielded_note(refusal, authz.wielding_admits(auth), auth)
        )


_NAMES_GIT_PROXY_IDENTITY = "git_proxy_identity is a platform admin's to set"


async def _namespace_taken(org: str, namespace: str) -> bool:
    from server.code.domain.index.repos import repo_for_namespace
    from server.identity.app.registration import namespace_claimable

    if repo_for_namespace(org, namespace) is not None:
        return True
    return not await namespace_claimable(org, namespace, kinds=("code",))


def _indexed(org: str, repo: str, git_remote: str, branch: str) -> bool:
    """`repo` @ `branch` is already indexed in the org, under whatever namespace."""
    want = repo_key(repo, git_remote)
    return any(
        c.org == org and c.git_branch == branch and repo_key(c.repo, c.git_remote) == want
        for c in code_repos.configured_repos()
    )


async def _register(
    *,
    org: str,
    namespace: str,
    repo: str,
    git_remote: str,
    provider: str,
    branch: str,
    classification: str,
    join_policy: str,
    github_token: str,
    path_prefixes: list[str],
    exclude: list[str],
    remote_head: str,
    exclude_generated: bool = True,
    scip_producer: str = "",
    git_proxy_identity: str = "",
    base_namespace: str = "",
    columns: Mapping[str, Any] | None = None,
) -> CodeRepoAddOutput:
    from server.auth.default_namespace import auth_off_subject
    from server.code.app.index.bootstrap import set_stage
    from server.code.app.index.registry import ensure_registered, sync_maintainers
    from server.code.store.index import CodeRepo
    from server.core.ch import get_client

    subject = current_caller()[0] or auth_off_subject()
    # Checked again under the account claim sign-up and register hold: the probe took time.
    async with account_change(org, namespace):
        if await _namespace_taken(org, namespace):
            raise ValidationError(
                f"{repo} @ {branch} is {namespace}, already in use here (join it if it is indexed)",
                code="REPO_EXISTS",
            )
        from server.identity.app.registration import namespace_row, put_back
        from server.identity.domain.take_back import kept_join_rule, soft_deleted

        row = await namespace_row(org, namespace)
        if kept := kept_join_rule(row):  # widening is code.repo.set_access's, confirmed
            classification = "restricted"
            join_policy = "closed" if "closed" in (kept, join_policy) else "approval"
        # Rows a removed namespace of this name left (N-1 clears none; the purge is
        # detached), emptied only once the name is this caller's.
        await _empty_tracker_links(org, namespace, detail="stale row of a removed namespace")
        # The grant first: a replica that has not loaded the entry yet sees the name in use.
        if subject:
            from server.identity.app.registration import grant_self_admin

            await grant_self_admin(org, namespace, subject)
        stored = False

        async def _store() -> None:
            nonlocal stored
            if soft_deleted(row):  # before the entry: no pass writes a soft-deleted row again
                from server.code.app.index.registry import describe, register_taken_back

                await register_taken_back(
                    org,
                    namespace,
                    describe(repo, branch),
                    row,
                    restricted=classification == "restricted",
                    join_policy=join_policy,
                )
            await reg.insert_entry(
                org=org,
                namespace=namespace,
                repo=repo,
                git_remote=git_remote,
                branch=branch,
                classification=classification,
                join_policy=join_policy,
                github_token=github_token,
                path_prefixes=path_prefixes,
                exclude=exclude,
                created_by=subject,
                exclude_generated=exclude_generated,
                scip_producer=scip_producer,
                git_proxy_identity=git_proxy_identity,
                base_namespace=base_namespace,
                columns=columns,
            )
            stored = True

        # To its end within the claims: a put-back is sent only once the take-back ended,
        # and an add cut short once its entry landed keeps the name.
        try:
            await to_its_end_within_claims(_store(), name=f"code.repo.add {namespace}")
        except BaseException:
            if not stored:  # deleted again, so the add can be retried
                await put_back([row])
            raise
        await reg.refresh_db_repos(force=True)
        cfg = next(
            (c for c in registry_repos() if c.org == org and c.namespace == namespace),
            None,
        )
        if cfg is not None:
            await ensure_registered(cfg, sync=False, account_held=True)  # synced after the claim
    if cfg is not None:  # outside the account claim, as the fan-out's own claims wait
        await sync_maintainers(cfg, get_client())
    code_repo = CodeRepo()
    await set_stage(code_repo, org, namespace, "queued", remote_head=remote_head[:12])
    return CodeRepoAddOutput(
        org=org,
        namespace=namespace,
        repo=repo,
        remote=git_remote,
        provider=provider,
        branch=branch,
        join_policy=join_policy,
        classification=classification,
        index_stage="queued",
        my_role="admin" if subject else "",
        remote_head=remote_head,
    )


async def _indexed_branches(org: str, repo: str, git_remote: str) -> list[dict[str, str]]:
    """The branches of the repository already indexed in `org` (config + registry). The
    namespace is named only where the caller may read it; elsewhere it is ''. One whose
    grant could not be read is '' too and noted (`identity: branch_namespace_unverified`)."""
    want = repo_key(repo, git_remote)
    out = []
    for c in code_repos.configured_repos():
        if c.org != org or repo_key(c.repo, c.git_remote) != want:
            continue
        readable = await authz.row_reach(org, c.namespace)
        if readable is None:
            degradations.partial("identity", "branch_namespace_unverified")
        out.append({"branch": c.git_branch, "namespace": c.namespace if readable else ""})
    return sorted(out, key=lambda x: x["branch"])


async def handle_code_repo_remote_branches(input: Any) -> Any:
    """The branches a Git remote shows for a repository with the
    token given (none for a public one), the default branch, which look like
    release branches, and which are indexed here already — so the add dialog
    can offer the choice instead of one text field."""
    require_code_intel()
    _require_self_service()
    _require_platform_admin()
    await _require_sandbox()
    _require_same_org(input.org)
    proxy_identity = str(getattr(input, "git_proxy_identity", "") or "")
    _require_git_proxy_admin(proxy_identity, _NAMES_GIT_PROXY_IDENTITY)
    try:
        repo, git_remote, provider = reg.normalize_remote(input.repo)
    except ValueError as e:
        raise ValidationError(str(e), code="BAD_REPO") from None
    _require_reachable(git_remote)
    token = input.access_token
    try:
        remote = await reg.remote_branches(
            repo, token, git_remote=git_remote, proxy_identity=proxy_identity
        )
    except ValueError as e:
        raise ValidationError(str(e), code="REMOTE_REFUSED") from None
    await reg.refresh_db_repos()
    indexed = await _indexed_branches(input.org, repo, git_remote)
    taken = {x["branch"] for x in indexed}
    ordered = remote["branches"]  # default, release newest-first, the rest
    q = str(getattr(input, "query", "") or "").strip().lower()
    limit = max(1, min(500, int(getattr(input, "limit", 60) or 60)))
    matching = [b for b in ordered if not q or q in b["name"].lower()]
    # the default and the indexed branches always ride, even past the limit
    # or outside the query, so the picker can show where the person stands
    keep = {remote["default_branch"], *taken}
    shown = [b for b in matching[:limit]]
    shown_names = {b["name"] for b in shown}
    shown += [b for b in ordered if b["name"] in keep and b["name"] not in shown_names]
    warnings = await _onboarding_warnings(provider)
    return CodeRepoRemoteBranchesOutput(
        org=input.org,
        repo=repo,
        remote=git_remote,
        provider=provider,
        warnings=warnings,
        default_branch=remote["default_branch"],
        branches=shown,
        suggested=[
            b["name"]
            for b in ordered
            if b["name"] != remote["default_branch"]
            and reg.RELEASE_BRANCH_RE.match(b["name"])
            and b["name"] not in taken
        ],
        indexed=indexed,
        cap=org_quota.limit(input.org, org_quota.CODE_REPOS) - await reg.active_count(input.org),
        total=len(ordered),
        matched=len(matching),
        truncated=len(matching) > len(shown),
        query=q,
    )


async def _onboarding_warnings(provider: str) -> list[str]:
    from server.code.app.index_status import _worker_passes_from_ledger

    try:
        passes = await _worker_passes_from_ledger()
    except Exception as exc:  # noqa: BLE001 — settings still provide a conservative answer
        degradations.partial("code_index", "worker_ledger_unread", exc)
        passes = {}
    warnings: list[str] = []
    if not settings.code_ingest_enabled and not (passes.get("code_ingest") or {}).get(
        "last_run_at"
    ):
        warnings.append(
            "No code_ingest worker is visible. The repository will stay queued until "
            "one is enabled or a CI job calls code.refresh for it."
        )
    if provider != "github":
        warnings.append(
            f"Source indexing works for {provider}; merged-PR history is currently GitHub-only."
        )
    return warnings


async def _add_extra_branches(
    input: CodeRepoAddInput,
    *,
    repo: str,
    git_remote: str,
    provider: str,
    primary: str,
    classification: str,
    join_policy: str,
) -> tuple[list[dict[str, str]], list[dict[str, str]]]:
    """The other branches chosen at add time, each its own
    index sharing the mirror. Refusals are per branch and never undo the
    ones already registered."""
    also: list[dict[str, str]] = []
    skipped: list[dict[str, str]] = []
    for raw in input.branches:
        branch = raw.strip()
        if not branch or branch == primary or any(a["branch"] == branch for a in also):
            continue
        if not reg.valid_branch(branch):
            skipped.append({"branch": branch, "reason": "not a branch name git accepts"})
            continue
        if not await _repo_room(input.org):
            skipped.append({"branch": branch, "reason": "the org's repository quota is reached"})
            continue
        # The remote first: what is indexed here is told only to a caller who reads it.
        try:
            head = await reg.remote_has_branch(
                repo,
                branch,
                input.access_token,
                git_remote=git_remote,
                proxy_identity=input.git_proxy_identity,
            )
        except ValueError as e:
            skipped.append({"branch": branch, "reason": str(e)})
            continue
        namespace = reg.namespace_for(repo, branch)
        if _indexed(input.org, repo, git_remote, branch):
            # The namespace that holds it may be restricted: it is not named.
            skipped.append({"branch": branch, "reason": "already indexed here"})
            continue
        if await _namespace_taken(input.org, namespace):
            skipped.append({"branch": branch, "reason": f"the namespace {namespace} is taken"})
            continue
        try:
            out = await _register(
                org=input.org,
                namespace=namespace,
                repo=repo,
                git_remote=git_remote,
                provider=provider,
                branch=branch,
                classification=classification,
                join_policy=join_policy,
                github_token=input.access_token,
                path_prefixes=[p.strip() for p in input.path_prefixes if p.strip()],
                exclude=[p.strip() for p in input.exclude if p.strip()],
                remote_head=head,
                exclude_generated=bool(input.exclude_generated),
                scip_producer=str(input.scip_producer or ""),
                git_proxy_identity=input.git_proxy_identity,
            )
        except ValidationError as e:  # taken meanwhile, before any write: its own sentence
            skipped.append({"branch": branch, "reason": e.message})
            continue
        except (GrantBusyError, NotClaimed) as e:  # busy or unreadable: nothing of it stored
            skipped.append({"branch": branch, "reason": caller_text(e)})
            continue
        except LoomServerError as e:  # failed or cut short under its claim
            logger.warning("extra branch %s of %s not registered: %s", branch, repo, e)
            why = caller_text(e)
            reason = f"{namespace}: {why}; it may be partly set up, check it before adding again"
            skipped.append({"branch": branch, "reason": reason})
            continue
        also.append({"branch": branch, "namespace": out.namespace, "remote_head": out.remote_head})
    return also, skipped


async def _repo_room(org: str) -> bool:
    """Whether the org holds fewer repository indexes than its limit: its own
    (`/v1/admin/tenant_quota.set`, unit `code_repos`), else `code_self_service_max_repos`."""
    return await reg.active_count(org) < org_quota.limit(org, org_quota.CODE_REPOS)


async def _require_repo_room(org: str) -> None:
    if not await _repo_room(org):
        raise RepoQuotaError(org_quota.limit(org, org_quota.CODE_REPOS))


async def handle_code_repo_add(input: CodeRepoAddInput) -> CodeRepoAddOutput:
    require_code_intel()
    _require_self_service()
    _require_platform_admin()
    await _require_sandbox()
    _require_same_org(input.org)
    _require_git_proxy_admin(input.git_proxy_identity, _NAMES_GIT_PROXY_IDENTITY)
    try:
        repo, git_remote, provider = reg.normalize_remote(input.repo)
    except ValueError as e:
        raise ValidationError(str(e), code="BAD_REPO") from None
    _require_reachable(git_remote)
    # Before any remote job: a full org spends none.
    await _require_repo_room(input.org)
    token, proxy_identity = input.access_token, input.git_proxy_identity
    branch = input.branch.strip()
    if not branch:
        try:
            discovered = await reg.remote_branches(
                repo, token, git_remote=git_remote, proxy_identity=proxy_identity
            )
        except ValueError as e:
            raise ValidationError(str(e), code="REMOTE_REFUSED") from None
        branch = str(discovered.get("default_branch") or "")
        if not branch:
            raise ValidationError(
                "the remote did not advertise a default branch", code="BAD_BRANCH"
            )
    if not reg.valid_branch(branch):
        raise ValidationError(f"{branch!r} is not a branch name git accepts", code="BAD_BRANCH")
    classification = input.classification
    # code.repo.add never registers a restricted repository open: a maintainer approves each reader.
    join_policy = "approval" if classification == "restricted" else input.join_policy
    # The remote first: what is indexed here is told only to a caller who reads it.
    try:
        head = await reg.remote_has_branch(
            repo, branch, token, git_remote=git_remote, proxy_identity=proxy_identity
        )
    except ValueError as e:
        raise ValidationError(str(e), code="REMOTE_REFUSED") from None
    namespace = reg.namespace_for(repo, branch)
    # Another replica's entry counts too: the duplicate check reads a fresh registry.
    await reg.refresh_db_repos(force=True)
    if _indexed(input.org, repo, git_remote, branch):
        # The namespace that holds it may be restricted: it is not named.
        raise ValidationError(
            f"{repo} @ {branch} is already indexed here; join it instead", code="REPO_EXISTS"
        )
    if await _namespace_taken(input.org, namespace):
        raise ValidationError(
            f"the namespace {namespace} that {repo} @ {branch} would get is taken in this org",
            code="REPO_EXISTS",
        )
    # Again after the remote calls, the last step before the register: another add of
    # the org may have taken the room meanwhile.
    await _require_repo_room(input.org)
    out = await _register(
        org=input.org,
        namespace=namespace,
        repo=repo,
        git_remote=git_remote,
        provider=provider,
        branch=branch,
        classification=classification,
        join_policy=join_policy,
        github_token=token,
        path_prefixes=[p.strip() for p in input.path_prefixes if p.strip()],
        exclude=[p.strip() for p in input.exclude if p.strip()],
        remote_head=head,
        exclude_generated=bool(input.exclude_generated),
        scip_producer=str(input.scip_producer or ""),
        git_proxy_identity=proxy_identity,
    )
    if input.branches:
        out.also, out.skipped = await _add_extra_branches(
            input,
            repo=repo,
            git_remote=git_remote,
            provider=provider,
            primary=branch,
            # As registered: a name taken back restricted makes the others restricted too.
            classification=out.classification,
            join_policy=out.join_policy,
        )
    return out


def repo_remove_all_audit_subject(input: CodeRepoRemoveAllInput, response: Any) -> dict[str, Any]:
    """What a repository's retirement records: the request and the namespaces it retired,
    retired and did not erase, and refused, which the anchor alone does not name."""
    subject = input.model_dump(mode="json")
    subject["removed"] = [r["namespace"] for r in response["removed"]]
    refused = response["refused"]
    subject["retired_not_erased"] = [r["namespace"] for r in refused if r.get("retired")]
    subject["refused"] = [r["namespace"] for r in refused if not r.get("retired")]
    return subject


def repo_add_audit_subject(input: CodeRepoAddInput, response: Any) -> dict[str, Any]:
    """What an add's audit row records: the request without the access token,
    whether one was given (`authenticated`), and what was registered (the branch
    a blank one resolved to, the effective join policy) with the namespaces the
    indexes got. `loom.audit_log` outlives the repository and must hold no secret."""
    subject = input.model_dump(mode="json", exclude={"access_token"})
    subject["authenticated"] = bool(input.access_token)
    for registered in ("repo", "branch", "join_policy", "classification", "namespace"):
        subject[registered] = response[registered]
    subject["also"] = [extra["namespace"] for extra in response["also"]]
    return subject


async def handle_code_repo_remove(input: CodeRepoRemoveInput) -> CodeRepoRemoveOutput:
    """A maintainer retires a repository index. The transport's ADMIN gate on the namespace is
    who may call. Needs `confirm` equal to the namespace, so a mis-clicked op cannot purge an
    index. An entry is retired whichever way it was added (`_deactivate_branch`), unless
    `_require_retirable` refuses it."""
    # Not behind the code switch: a retirement only deletes, so a maintainer can
    # remove an index on a deployment that has code intelligence off.
    from server.code.app.index import retire
    from server.code.domain.index.repos import repo_for_namespace
    from server.core.ch import get_client
    from server.erasure.app.namespace_purge import erase_namespaces_detached

    _require_same_org(input.org)
    if input.confirm.strip() != input.namespace:
        raise ValidationError(
            f"type the namespace ({input.namespace}) in `confirm` to retire it",
            code="CONFIRM_REQUIRED",
        )
    await reg.refresh_db_repos(force=True)
    cfg = repo_for_namespace(input.org, input.namespace)
    if cfg is None:
        raise ValidationError(f"{input.namespace} is not a repository index", code="NOT_A_REPO")
    await _require_retirable(cfg)
    requester = current_caller()[0] or "code.repo.remove"
    tables = await retire.code_tables_keyed_by_namespace(get_client())
    registry_off, sources_off = await _deactivate_branch(cfg, requester=requester)
    out = await _finish_retirement(cfg, registry_off, sources_off, purged_tables=len(tables))
    out.erasure_id = await erase_namespaces_detached(
        cfg.org, [cfg.namespace], requester=requester, external=False
    )
    out.mirror_removed = await _remove_mirror(cfg)
    return out


async def handle_code_repo_remove_all(input: CodeRepoRemoveAllInput) -> CodeRepoRemoveAllOutput:
    """A maintainer retires the branches of a repository their confirmation named, in one
    call. The transport's ADMIN gate on `namespace` (any branch) is who may call, and
    `confirm` must equal the repository's name. Only the listed `namespaces` are retired,
    so the call erases no more than the confirmation showed. ADMIN is checked again on
    each listed branch: one the caller lacks it on is answered NOT_A_REPO, as a namespace
    that is no branch of the repository is, and an unverifiable check refuses the whole
    call before anything is retired. Every listed namespace ends in `removed` or
    `refused`. The named branch goes last, so a retry still has its anchor. One erasure
    saga purges every retired branch, so each table takes one mutation rather than one
    per branch; if the process dies before it starts, the branches already retired are
    erased with `erasure.request`."""
    from server.code.app.index import retire
    from server.code.domain.index.repos import repo_for_namespace, repo_members
    from server.core.ch import get_client

    _require_same_org(input.org)
    await reg.refresh_db_repos(force=True)
    cfg = repo_for_namespace(input.org, input.namespace)
    if cfg is None:
        raise ValidationError(f"{input.namespace} is not a repository index", code="NOT_A_REPO")
    if input.confirm.strip() != cfg.repo:
        raise ValidationError(
            f"type the repository ({cfg.repo}) in `confirm` to retire every branch of it",
            code="CONFIRM_REQUIRED",
        )
    requester = current_caller()[0] or "code.repo.remove_all"
    listed = set(input.namespaces)
    mine: list[Any] = []
    for branch in repo_members(input.org, cfg.repo):
        if branch.namespace not in listed:
            continue
        reach = await authz.row_reach(input.org, branch.namespace, Role.ADMIN)
        if reach is None:
            raise BackendUnavailableError("admin access to every branch could not be verified")
        if reach:
            mine.append(branch)
    mine.sort(key=lambda b: b.namespace == input.namespace)
    out = CodeRepoRemoveAllOutput(org=input.org, repo=cfg.repo)
    # A listed namespace the caller cannot administer reads as one that is no branch.
    for ns in sorted(listed - {b.namespace for b in mine}):
        out.refused.append(
            CodeRepoRemoveRefused(
                namespace=ns,
                branch="",
                code="NOT_A_REPO",
                message=f"{ns} is not a branch index of {cfg.repo}",
            )
        )
    tables = await retire.code_tables_keyed_by_namespace(get_client()) if mine else []
    for branch in mine:
        try:
            await _require_retirable(branch)
            registry_off, sources_off = await _deactivate_branch(branch, requester=requester)
        except Exception as e:  # noqa: BLE001 — one branch's failure must not hide the rest
            logger.warning("code.repo.remove_all: %s not retired: %s", branch.label, e)
            out.refused.append(_refusal(branch.namespace, branch.git_branch, e))
            continue
        try:
            done = await _finish_retirement(branch, registry_off, sources_off, len(tables))
        except Exception as e:  # noqa: BLE001 — a retired branch must be reported as one
            logger.warning("code.repo.remove_all: %s retired, not erased: %s", branch.label, e)
            out.refused.append(_refusal(branch.namespace, branch.git_branch, e, retired=True))
            continue
        out.removed.append(done)
    if out.removed:
        await _erase_retired(out, requester=requester)
    by_namespace = {b.namespace: b for b in mine}
    for r in out.removed:
        r.mirror_removed = await _remove_mirror(by_namespace[r.namespace])
    return out


async def _erase_retired(out: CodeRepoRemoveAllOutput, *, requester: str) -> None:
    """Start one erasure saga over every branch `out` retired and name it on each. When it
    cannot start, every one of them moves to `refused` as `retired`: retired, and not
    erased."""
    from server.erasure.app.namespace_purge import erase_namespaces_detached

    namespaces = [r.namespace for r in out.removed]
    try:
        erasure_id = await erase_namespaces_detached(
            out.org,
            namespaces,
            requester=requester,
            external=False,
        )
    except Exception as e:  # noqa: BLE001 — the branches retired so far must be reported
        logger.warning("code.repo.remove_all: erasure of %s not started: %s", namespaces, e)
        out.refused.extend(_refusal(r.namespace, r.branch, e, retired=True) for r in out.removed)
        out.removed = []
        return
    for r in out.removed:
        r.erasure_id = erasure_id


# A branch whose registry row is already retired: no longer listed, so a retry cannot
# reach it, and its rows wait for an erasure.
_RETIRED_NOT_ERASED = (
    "retired, and not erased: the server log names the step; erase the namespace with "
    "erasure.request"
)


def _refusal(
    namespace: str, branch: str, e: Exception, *, retired: bool = False
) -> CodeRepoRemoveRefused:
    """A branch `code.repo.remove_all` did not wholly retire: the error's code, and a
    refusal's own message, else a generic one, so an internal error's text stays in the
    log. A `retired` branch is no longer listed: its message names erasure.request, never
    the error's own retry text. Otherwise the branch is still listed, to retry."""
    detail = e.to_detail() if isinstance(e, LoomServerError) else {}
    message = _RETIRED_NOT_ERASED if retired else detail.get("message")
    return CodeRepoRemoveRefused(
        namespace=namespace,
        branch=branch,
        code=str(detail.get("code") or "INTERNAL_ERROR"),
        message=str(
            message or "the retirement did not finish: the server log names the step; retry"
        ),
        retired=retired,
    )


async def _require_retirable(cfg: Any) -> None:
    """Refuse `cfg` when it cannot be retired. A retirement erases its whole namespace. A
    page entry's namespace is the one its add registered; an operator entry's is the one
    the configuration names, refused unless its directory row is a code namespace: the
    code plane writes that row only for a name with none, so a namespace that had another
    directory row first keeps it and is refused. An operator entry's retirement is a
    registry row (`reg.retire_operator_entry`): with self-service off no registry is read,
    so nothing would keep it retired."""
    from server.core.ch import get_client

    if cfg.source == "registry":
        return
    if not settings.code_self_service_enabled:
        raise ValidationError(
            f"{cfg.namespace} comes from the deployment's configuration and self-service "
            "is off, so no retirement would hold; remove the entry from the configuration",
            code="REPO_FROM_CONFIG",
        )
    row = await _directory_row(get_client(), cfg.org, cfg.namespace)
    if row is None or row.get("kind") != "code":
        raise ValidationError(
            f"{cfg.namespace} is not a namespace of its own for the index: retiring it would "
            "erase what else it holds; remove the entry from the configuration",
            code="REPO_NAMESPACE_SHARED",
        )


async def _deactivate_branch(cfg: Any, *, requester: str) -> tuple[bool, list[str]]:
    """Stop listing one entry: its tracker links and sources go, then a page entry's
    registry row goes inactive and an operator entry gets a removed `page` row for its
    namespace, which every replica reads as an entry not to list. Answers whether a
    registry row changed and the sources retired. `requester` is the caller's principal,
    or the op with none. A failure before the registry write lands leaves the entry
    listed, to retry; one after it (the change's bound, the claims' release) is logged
    and the retirement goes on, as a retry would find no entry."""
    from server.code.app.index import retire
    from server.core.ch import get_client
    from server.knowledge.app.legal_holds import assert_namespace_not_held
    from server.knowledge.app.sources import deactivate_namespace_sources, sources_lease

    org, namespace = cfg.org, cfg.namespace
    ch = get_client()
    landed = registry_off = False  # whether the registry write landed, and changed a row

    async def _unlist() -> None:
        nonlocal landed, registry_off
        if cfg.source == "registry":
            registry_off = await retire.deactivate_registry_row(ch, org, namespace)
        else:
            await reg.retire_operator_entry(cfg, retired_by=requester, ch=ch)
            registry_off = True
        landed = True
        # Until the caller's saga is registered this line names the namespace for an
        # `erasure.request`, should the process die first.
        logger.info("code repo %s retired; awaiting its erasure", cfg.label)

    sources_off: list[str] = []
    try:
        # set_access's account claim: it cannot write the row back to life; busy refuses.
        async with sources_lease(org, namespace), account_change(org, namespace):
            # First, under the lock a placement writes under: a namespace under legal hold
            # keeps its links, sources and registry row, so a retry after the release
            # still finds the repository.
            await assert_namespace_not_held(org, namespace, removal="code.repo.remove")
            # Past the registry row a retry finds no repository to purge, so the namespace
            # delete and the purge's registration after it start with about a minute in
            # hand. Checked before the first write, so a refused branch keeps its links
            # and sources.
            left = write_deadline.left_s()
            if left is not None and left <= write_deadline.HANDOFF_BEFORE_DEADLINE_S:
                raise RequestDeadlineError(
                    "too close to the request's write deadline to retire the repository; retry it"
                )
            # First, so a failed clear stops the removal while it can be retried.
            await _empty_tracker_links(org, namespace, detail="repository removed")
            # Sources before the registry row, so a failure in between leaves the
            # repository registered to retry.
            sources_off = await deactivate_namespace_sources(org, namespace)
            # To its end within the claims, as code.repo.add's write: whether one the
            # change's bound cuts landed is known.
            await to_its_end_within_claims(_unlist(), name=f"code.repo.remove {namespace}")
    except Exception as e:  # past the registry write, the retirement goes on
        if not landed:
            raise
        logger.warning("code repo %s retired, then: %s", cfg.label, e)
    if cfg.source != "registry":
        logger.warning(
            "code repo %s retired; the deployment configuration still lists it: "
            "remove the entry there",
            cfg.label,
        )
    return registry_off, sources_off


async def _finish_retirement(
    cfg: Any, registry_off: bool, sources_off: list[str], purged_tables: int
) -> CodeRepoRemoveOutput:
    """After `_deactivate_branch`: this replica's snapshot drops the entry and the directory
    row goes inactive, so readers are refused. The rows then leave through an erasure saga
    the caller starts over the namespaces it retired (`namespace_list`, loom-only,
    checkpointed, resumed by erasure_recovery if the process dies, and proven by the
    residue census), setting `erasure_id`; only then does it remove the mirror
    (`_remove_mirror`), so nothing slower stands between the directory delete and the
    saga's ledger row."""
    from server.identity.api.models import NamespaceDeleteInput
    from server.identity.app.namespace import handle_namespace_delete

    org, namespace = cfg.org, cfg.namespace
    await reg.refresh_db_repos(force=True)
    try:
        directory = await handle_namespace_delete(
            NamespaceDeleteInput(org=org, namespace=namespace)
        )
    except LegalHoldError:
        # A hold placed after the lock above was released: the namespace stays with its
        # held documents, and the erasure the caller starts skips them.
        logger.info("code repo %s retired; its namespace stays under legal hold", cfg.label)
        deleted, retired_since, held = False, [], True
    else:
        deleted, retired_since, held = bool(directory.deleted), directory.sources_retired, False
    return CodeRepoRemoveOutput(
        org=org,
        namespace=namespace,
        repo=cfg.repo,
        branch=cfg.git_branch,
        registry_deactivated=registry_off,
        directory_deactivated=deleted,
        purged_tables=purged_tables,
        erasure_id="",
        mirror_removed=False,
        # The namespace delete retires a source added after the lease above was released.
        sources_deactivated=sorted({*sources_off, *retired_since}),
        namespace_under_legal_hold=held,
    )


async def _remove_mirror(cfg: Any) -> bool:
    """Remove a retired entry's mirror when no listed entry uses it, after its erasure is
    registered."""
    from server.code.app.index import retire
    from server.code.domain.index.repos import configured_repos

    return await retire.remove_mirror_if_orphaned(cfg, configured_repos())


def inherited_rules(src: code_repos.RepoConfig) -> dict[str, Any]:
    """How a branch added from `src` is indexed, the keywords of `_register`: the path
    prefixes and exclusion rules of the index it is added from (`embed_exclude` among the
    `columns`), so the two index the same paths and embed the same chunks, its compiler
    tier (`scip_producer`; in `columns` the further tiers and the TypeScript projects: a
    tier switched off there is off here) and what it takes in beyond the path rules.
    `src` is the entry as resolved, an operator's or a row, and an operator entry spells
    the whole tree `("",)`, which a row holds as no prefix."""
    return {
        "path_prefixes": [p for p in src.path_prefixes if p],
        "exclude": list(src.exclude),
        "exclude_generated": src.exclude_generated,
        "scip_producer": src.scip_producer,
        "columns": reg.indexing_columns(src),
    }


async def handle_code_repo_add_branch(input: CodeRepoAddBranchInput) -> CodeRepoAddOutput:
    require_code_intel()
    _require_self_service()
    _require_platform_admin()
    _require_same_org(input.org)
    from server.code.domain.index.repos import repo_for_namespace
    from server.code.store.index import CodeRepo

    await reg.refresh_db_repos(force=True)
    src: Any = repo_for_namespace(input.org, input.namespace)
    if src is None:
        raise ValidationError(f"{input.namespace} is not a repository index", code="NOT_A_REPO")
    # Before the sandbox is asked for: with it or without, no branch of this entry is
    # fetched here.
    if code_repos.externally_indexed(src):
        raise ValidationError(
            f"{input.namespace} {code_repos.INDEXED_ELSEWHERE}: this deployment cannot "
            "fetch a branch of it",
            code="INDEXED_ELSEWHERE",
        )
    await _require_sandbox()
    # The branch inherits the entry's git proxy identity: as for naming one in an add.
    _require_git_proxy_admin(
        src.git_proxy_identity,
        f"{input.namespace} carries a git proxy identity: a platform admin adds its branches",
    )
    _require_reachable(src.git_remote or reg.remote_for(src.repo))
    branch = input.branch.strip()
    if not reg.valid_branch(branch):
        raise ValidationError(f"{branch!r} is not a branch name git accepts", code="BAD_BRANCH")
    if await awaits_first_index(src, CodeRepo()):
        # The operator may still restrict the entry before its backfill; a branch
        # added now would be a standard index of the same repository.
        raise ValidationError(
            f"{input.namespace} has no first index yet; add its branches after "
            "`loom code backfill`",
            code="REPO_NOT_INDEXED",
        )
    from server.auth.directory import ClassificationUnavailable
    from server.core.ch import get_client
    from server.identity.app.namespace_classification import is_restricted
    from server.identity.domain.join_policy import effective_join_policy

    # The entry may be restricted or closed by its directory row alone; the branch
    # is too. Read before any remote call, so an outage refuses with no traffic.
    try:
        restricted = await is_restricted(input.org, input.namespace)
    except ClassificationUnavailable:
        raise BackendUnavailableError(
            f"the classification of {input.namespace} cannot be read; retry"
        ) from None
    # A failed read raises the client's own backend error: nothing is registered.
    row = await _directory_row(get_client(), input.org, input.namespace)
    # The row read here may be newer than the classification snapshot.
    restricted = restricted or (row is not None and row.get("classification") == "restricted")
    if row is not None and effective_join_policy(row) == "closed":
        join_policy = "closed"
    elif src.public and not restricted:
        join_policy = "open"
    else:
        join_policy = "approval"
    namespace = reg.namespace_for(src.repo, branch)
    if _indexed(input.org, src.repo, src.git_remote, branch):
        raise ValidationError(f"{src.repo} @ {branch} is already indexed here", code="REPO_EXISTS")
    if await _namespace_taken(input.org, namespace):
        raise ValidationError(
            f"the namespace {namespace} that {src.repo} @ {branch} would get is taken in this org",
            code="REPO_EXISTS",
        )
    await _require_repo_room(input.org)
    try:
        head = await reg.remote_has_branch(
            src.repo,
            branch,
            src.github_token,
            git_remote=src.git_remote,
            proxy_identity=src.git_proxy_identity,
        )
    except ValueError as e:
        raise ValidationError(str(e), code="REMOTE_REFUSED") from None
    await _require_repo_room(input.org)  # again, after the remote call
    out = await _register(
        org=input.org,
        namespace=namespace,
        repo=src.repo,
        git_remote=src.git_remote,
        provider=reg.normalize_remote(src.git_remote)[2],
        branch=branch,
        classification="restricted" if restricted else src.classification,
        join_policy=join_policy,
        github_token=src.github_token,
        **inherited_rules(src),
        remote_head=head,
        git_proxy_identity=src.git_proxy_identity,
        base_namespace=src.namespace,
    )
    await _inherit_tracker_links(input.org, input.namespace, namespace)
    return out


async def _empty_tracker_links(org: str, namespace: str, *, detail: str) -> None:
    """Empty the link rows that hold a value and drop the name from this process's
    snapshot; an absent row stays absent, since an empty `qa_binding` reads as cleared."""
    from server.code.store.index import CodeRepo
    from server.tracker.app import binding

    repo = CodeRepo()
    with own_write_reads():  # a link written a moment ago on another replica counts
        for key in (binding.BRANCH_OF_KEY, binding.OVERRIDE_KEY):
            if await repo.get_state_or_none(org, namespace, key):
                await repo.set_state(org, namespace, key, "", detail=detail)
    binding.forget_links(org, namespace)


async def _inherit_tracker_links(org: str, source_ns: str, namespace: str) -> None:
    """Follow an operator root (`qa_branch_of`, written last) or copy the source's own
    row; see code-index-architecture.md."""
    from server.code.store.index import CodeRepo
    from server.tracker.app import binding

    repo = CodeRepo()
    try:
        operator = binding.operator_repositories()
        if (org, source_ns) in operator:
            # An operator entry is its own root, whatever row a removed namespace left there.
            root, own = source_ns, None
        else:
            # Read-your-writes: a link the source's maintainer cleared a moment ago must
            # not be copied from a lagging replica.
            with own_write_reads():
                root = await repo.get_state(org, source_ns, binding.BRANCH_OF_KEY) or source_ns
                # As it is, "" included: a source branch whose maintainer cleared it must
                # not hand its own branch back to the root's links.
                own = await repo.get_state_or_none(org, source_ns, binding.OVERRIDE_KEY)
        if own is not None:
            await repo.set_state(
                org,
                namespace,
                binding.OVERRIDE_KEY,
                binding.encode_binding(binding.parse_binding(own)),
                detail=f"tracker links of {source_ns}",
            )
        # Only an operator root: a self-service root's branch would start reading the map
        # if the operator later configured the root's name.
        if (org, root) in operator:
            await repo.set_state(
                org, namespace, binding.BRANCH_OF_KEY, root, detail=f"branch of {root}"
            )
    except Exception as e:  # noqa: BLE001 — the branch is registered; its links can be set by hand
        logger.warning(
            "code.repo.add_branch: tracker links of %s/%s not fully written: %s", org, namespace, e
        )
        return
    await binding.refresh_overrides(force=True)


# ---------------------------------------------------------------------------
# A maintainer sets a repository's access and its knowledge source
# ---------------------------------------------------------------------------

_CLASSIFICATIONS = ("standard", "restricted")
_JOIN_POLICIES = ("open", "approval", "closed")


async def _directory_row(ch: Any, org: str, namespace: str) -> dict[str, Any] | None:
    from server.identity.app.registration import namespace_row

    return await namespace_row(org, namespace, ch=ch)


def _require_confirm(input: Any) -> None:
    """Widening restricted → standard needs `confirm` = namespace."""
    if input.confirm.strip() != input.namespace:
        raise ValidationError(
            f"opening a restricted repository: type the namespace ({input.namespace}) in `confirm`",
            code="CONFIRM_REQUIRED",
        )


async def _require_widening(input: Any, subject: str, ch: Any) -> None:
    """Widening a restricted branch, under the call's claims: `confirm` = namespace, and
    an admin grant of the caller's own there. A copy the next sync revokes, or one revoked
    since the gate passed, must not widen the branch and keep itself."""
    from server.code.app.index import maintainers

    _require_confirm(input)
    if current_auth() is None:
        return  # auth off: no principal to hold a grant
    if not await maintainers.holds_own_admin(ch, input.org, input.namespace, subject):
        raise AuthInsufficientError(
            f"{input.namespace} is restricted and you hold no admin grant of your own there "
            "(a copy that does not come from one of the repository's operator entries does "
            "not count); ask one of its admins"
        )


async def handle_code_repo_set_access(input: Any) -> Any:
    """The repository's maintainer (the transport's ADMIN gate
    on the namespace) sets its classification and join policy. The decision
    lands as a registry row that wins over the deployment's entry
    (`repos._with_registry`) and as a new version of the directory row, so
    both authorization inputs agree; this process enforces at once (a restriction
    joins the classification snapshot, a widening drops it), and every other
    process re-reads the row
    within `code_repos_refresh_seconds`. Widening restricted → standard
    needs `confirm` = namespace; this op never sets a restricted index `open`. The change
    then syncs the repository's maintainers, quietly: a restriction's failed sync is
    finished by the ingest pass, a widening's by the next sync of the repository."""
    require_code_intel()
    from server.code.domain.index.repos import repo_for_namespace
    from server.core.ch import get_client
    from server.identity.app import namespace_classification as nc

    _require_same_org(input.org)
    cls = str(input.classification or "").strip().lower()
    pol = str(input.join_policy or "").strip().lower()
    if cls not in _CLASSIFICATIONS:
        raise ValidationError(
            f"classification must be one of {_CLASSIFICATIONS}", code="BAD_CLASSIFICATION"
        )
    if pol not in _JOIN_POLICIES:
        raise ValidationError(
            f"join_policy must be one of {_JOIN_POLICIES}", code="BAD_JOIN_POLICY"
        )
    if cls == "restricted" and pol == "open":
        raise ValidationError(
            "code.repo.set_access never sets a restricted repository open — "
            "choose approval or closed",
            code="RESTRICTED_NOT_OPEN",
        )
    await reg.refresh_db_repos(force=True)
    cfg: Any = repo_for_namespace(input.org, input.namespace)
    if cfg is None:
        raise ValidationError(f"{input.namespace} is not a repository index", code="NOT_A_REPO")
    if str(cfg.classification) == "restricted" and cls == "standard":
        _require_confirm(input)  # before any claim; the row read under them may say so too
    ch = get_client()
    subject, _org = current_caller()
    from server.code.app.index import maintainers

    # The account claim (every directory-row writer's, and an add's); the admins claims
    # order a fan-out write onto this branch before the sync below.
    async with (
        account_change(input.org, input.namespace),
        admins_change(input.org, maintainers.repo_claim_key(str(cfg.repo))),
        admins_change(input.org, input.namespace),
    ):
        row = await _directory_row(ch, input.org, input.namespace)
        # Restricted by the snapshot or by the row read here, which may be newer.
        was_restricted = "restricted" in (
            str(cfg.classification),
            (row or {}).get("classification"),
        )
        if was_restricted and cls == "standard":
            await _require_widening(input, subject, ch)
        previous_policy = str(
            (row or {}).get("join_policy") or ("open" if cfg.public else "approval")
        )
        # A removed branch is refused before either row is written.
        current = await reg.live_row(cfg, ch)
        # The directory row first, which every replica reads now: a restriction cut short
        # after it still stops copies, and the registrar widens no row newer than the
        # access row.
        directory_updated = False
        if row is None and cfg.source == "registry":
            # Not registered yet: a copy onto it reads the directory row, so the
            # decision is written there now rather than waiting for the ingest pass.
            from server.code.app.index.registry import describe, insert_first_row

            await insert_first_row(
                ch,
                org=cfg.org,
                namespace=cfg.namespace,
                description=describe(cfg.repo, cfg.git_branch),
                restricted=cls == "restricted",
                join_policy=pol,
            )
            directory_updated = True
        elif row is not None:
            new_row = dict(row)
            new_row.update(
                {
                    "classification": cls,
                    "join_policy": pol,
                    "visibility": "private",
                    "updated_at": datetime.now(UTC).replace(microsecond=0, tzinfo=None),
                }
            )
            with authz.identity_write(cfg.org):
                await ch.insert("loom.namespaces", [new_row])
            directory_updated = True
        await reg.upsert_access(
            cfg,
            classification=cls,
            join_policy=pol,
            created_by=subject or "maintainer",
            current=current,
            ch=ch,
        )
    with sequential_reads():  # the sync below reads this snapshot
        await reg.refresh_db_repos(force=True, ch=ch)
    if cls == "restricted":
        # Joins this process's snapshot at once; a reset first would leave it nothing
        # to join, and the next request would wait on a directory read instead.
        nc.note_restricted(input.org, input.namespace)
        # This host's mirror at once; every other host's at its next mirror round.
        await asyncio.to_thread(restrict_entry, cfg)
    else:
        nc.reset()  # a widening drops the stale restricted entry
    await maintainers.sync_quietly(input.org, input.namespace, ch=ch)
    return CodeRepoSetAccessOutput(
        org=input.org,
        namespace=input.namespace,
        repo=str(cfg.repo),
        classification=cls,
        join_policy=pol,
        previous_classification="restricted" if was_restricted else "standard",
        previous_join_policy=previous_policy,
        directory_updated=directory_updated,
        effective_within_s=int(settings.code_repos_refresh_seconds),
    )


async def handle_code_repo_set_source(input: Any) -> Any:
    """The maintainer sets the trackers this repository reads, primary first
    (`CodeRepoSetSourceInput`). The links are the `binding.OVERRIDE_KEY` state row of the code
    namespace (comma-joined); `tracker_namespaces_for` reads it before the deployment's map."""
    require_code_intel()
    from server.code.domain.index.repos import repo_for_namespace
    from server.code.store.index import CodeRepo
    from server.tracker.app import binding

    _require_same_org(input.org)
    await reg.refresh_db_repos(force=True)
    cfg = repo_for_namespace(input.org, input.namespace)
    if cfg is None:
        raise ValidationError(f"{input.namespace} is not a repository index", code="NOT_A_REPO")
    await binding.refresh_overrides(force=True)
    previous = binding.tracker_namespaces_for(input.org, input.namespace)
    # This repository's own stored links, read for its org and raising when unread, with
    # read-your-writes: a link cleared a moment ago must count as new again.
    with own_write_reads():
        stored = binding.parse_binding(
            await CodeRepo().get_state(input.org, input.namespace, binding.OVERRIDE_KEY)
        )
    wanted = binding.parse_binding(input.tracker_namespaces)
    # A link the repository's stored links do not hold needs the tracker's admin; one only
    # the operator map holds counts as new.
    targets = [await _tracker_or_refuse(input.org, qa, new=qa not in stored) for qa in wanted]
    # A record reads only the repositories it names (`splitByChar('#', source_id)[1] IN
    # repos`), so a link to one that does not name this repository answers nothing — said, not
    # refused (a fork may mean to read its upstream's record)
    repo = cfg.repo
    missing = [
        (qa, t)
        for qa, t in zip(wanted, targets, strict=True)
        if repo not in tuple(getattr(t, "repos", ()) or ())
    ]
    subject, _org = current_caller()
    await CodeRepo().set_state(
        input.org,
        input.namespace,
        binding.OVERRIDE_KEY,
        binding.encode_binding(wanted),
        detail=f"tracker links set by {subject or 'maintainer'}",
    )
    await binding.refresh_overrides(force=True)
    following = binding.branches_following(input.org, input.namespace) if wanted else []
    return CodeRepoSetSourceOutput(
        org=input.org,
        namespace=input.namespace,
        tracker_namespaces=wanted,
        previous_tracker_namespaces=previous,
        effective_within_s=int(settings.code_repos_refresh_seconds),
        not_covering=[qa for qa, _ in missing],
        warning="; ".join(
            [
                f"{qa} names {', '.join(getattr(t, 'repos', ()) or ()) or 'no repository'}, "
                f"not {repo}: its reads will not return {repo}'s issues and PRs"
                for qa, t in missing
            ]
            + ([f"the readers of {', '.join(following)} read these links too"] if following else [])
        ),
    )


async def handle_code_repo_set_documents(
    input: CodeRepoSetDocumentsInput,
) -> CodeRepoSetDocumentsOutput:
    """The maintainer turns the repository's Markdown files into documents, or off, and
    sets the automatic anchors of the documents it scopes: the `repo_documents` state row
    of the repository's trunk code namespace (`repo_documents.Options`). The ingest pass
    reads it (`index.repo_documents`): it brings the files over at its next pass, and
    retires the documents it wrote once the option is off. A changed switch or exclusion
    has the anchor worker bring the documents in the repository's scope to it."""
    require_code_intel()
    from server.code.app.repo_scope import trunk_namespace_of
    from server.code.domain.index.repos import repo_for_namespace
    from server.code.store.index import CodeRepo

    # the knowledge plane imports server.code.app modules
    from server.knowledge.app import anchor_reconcile

    _require_same_org(input.org)
    await reg.refresh_db_repos(force=True)
    cfg = repo_for_namespace(input.org, input.namespace)
    if cfg is None:
        raise ValidationError(f"{input.namespace} is not a repository index", code="NOT_A_REPO")
    trunk = trunk_namespace_of(input.org, input.namespace)
    if trunk != input.namespace:
        raise ValidationError(
            f"{input.namespace} is a branch index of {cfg.repo}: a repository's documents "
            f"are set on its trunk code namespace, {trunk}"
        )
    repo_id = docs.repo_id(cfg.git_remote, cfg.repo)
    if not repo_id:
        raise ValidationError(
            f"{cfg.repo} has no remote that names a host, an owner and a name, so its "
            "files have no document address"
        )
    paths = [p.strip() for p in input.paths] or list(docs.DEFAULT_PATHS)
    if problem := docs.glob_problem(paths):
        raise ValidationError(problem)
    template = input.link_template.strip()
    if template and not template.startswith("https://"):
        raise ValidationError("link_template is an https URL: a document stores no other link")
    exclude = _exclusions(input.auto_anchor_exclude)
    repo = CodeRepo()
    with own_write_reads():  # the option set a moment ago on another replica is the previous one
        state = await repo.all_state(input.org, input.namespace)
    previous = docs.parse((state.get(docs.STATE_KEY) or {}).get("detail")) or docs.Options()
    wanted = _anchor_switches(
        replace(previous, enabled=input.enabled, paths=tuple(paths), link_template=template),
        auto_anchors=input.auto_anchors,
        exclude=exclude,
        body_marks=input.body_marks,
    )
    await _judge_anchor_switches(input.org, input.namespace, previous, wanted)
    await repo.set_state(
        input.org,
        input.namespace,
        docs.STATE_KEY,
        "on" if wanted.enabled else "off",
        detail=wanted.detail(),
    )
    if wanted.anchor_switches() != previous.anchor_switches():
        await anchor_reconcile.focus(input.org, repo_id=repo_id)
    return CodeRepoSetDocumentsOutput(
        org=input.org,
        namespace=input.namespace,
        enabled=wanted.enabled,
        paths=list(wanted.paths),
        link_template=wanted.link_template,
        previous_enabled=previous.enabled,
        previous_paths=list(previous.paths),
        previous_link_template=previous.link_template,
        auto_anchors=wanted.auto_anchors,
        previous_auto_anchors=previous.auto_anchors,
        auto_anchor_exclude=list(wanted.auto_anchor_exclude),
        previous_auto_anchor_exclude=list(previous.auto_anchor_exclude),
        body_marks=wanted.body_marks,
        previous_body_marks=previous.body_marks,
    )


async def _judge_anchor_switches(
    org: str, code_namespace: str, previous: docs.Options, wanted: docs.Options
) -> None:
    """Refuse, before it is stored, an agent's switch that would close marks on protected
    documents anchored in the repository (`document_rules.judge_scope_change`): automatic
    anchors turned off, or an exclusion glob added."""
    # the knowledge plane imports server.code.app modules
    from server.knowledge.app import document_rules

    actor = document_rules.review_actor()
    if previous.auto_anchors and not wanted.auto_anchors:
        await document_rules.judge_scope_change(
            org, act="auto_anchors_off", actor=actor, code_namespace=code_namespace
        )
    if set(wanted.auto_anchor_exclude) - set(previous.auto_anchor_exclude):
        await document_rules.judge_scope_change(
            org, act="auto_anchor_exclude", actor=actor, code_namespace=code_namespace
        )


def _exclusions(globs: list[str] | None) -> tuple[str, ...] | None:
    """The exclusion globs in their stored form, each once; None keeps the stored ones."""
    if globs is None:
        return None
    stored: dict[str, None] = {}
    for glob in globs:
        try:
            stored[compile_glob(glob).text] = None
        except GlobSyntax as e:
            raise ValidationError(
                f"auto_anchor_exclude: {glob!r} is not a glob Loom reads",
                reason=e.reason,
                field="auto_anchor_exclude",
            ) from None
    return tuple(stored)


def _anchor_switches(
    options: docs.Options,
    *,
    auto_anchors: bool | None,
    exclude: tuple[str, ...] | None,
    body_marks: docs.BodyMarks | None,
) -> docs.Options:
    """`options` with the switches the call names, keeping each one it passes as None; a
    changed switch or exclusion list records who changed it, when and through which
    client, as the closes it causes are theirs."""
    from server.knowledge.app import client_channel
    from server.knowledge.domain.marks import iso
    from server.memory.app.provenance import setter_actor

    wanted = replace(
        options,
        auto_anchors=options.auto_anchors if auto_anchors is None else auto_anchors,
        auto_anchor_exclude=options.auto_anchor_exclude if exclude is None else exclude,
        body_marks=body_marks or options.body_marks,
    )
    if wanted.anchor_switches() == options.anchor_switches():
        # the same exclusions in another order change nothing: the stored order stays
        return replace(wanted, auto_anchor_exclude=options.auto_anchor_exclude)
    actor = setter_actor()
    return replace(
        wanted,
        auto_anchors_set_by=actor,
        auto_anchors_set_at=iso(datetime.now(UTC)),
        auto_anchors_channel=client_channel.resolve(None, actor=actor),
    )


async def _tracker_or_refuse(org: str, qa: str, *, new: bool) -> Any:
    """The tracker namespace `qa` names, or NOT_A_TRACKER_NAMESPACE. A `new` link also
    needs the caller to administer it, restricted or not: a linked standard tracker is
    read by every reader of the repository. A reader of it gets 403; anyone else gets
    NOT_A_TRACKER_NAMESPACE."""
    from server.auth.authz import row_in_scope
    from server.tracker.domain.namespaces import tracker_namespace

    if tracker_namespace(org, qa) is None:
        # A source registered a moment ago on another process is in the registry before this
        # process's snapshot (refresh cadence tracker_sources_refresh_seconds) — read it before
        # refusing
        from server.tracker.app import registry_sources

        await registry_sources.refresh_db_sources(force=True)
    target = tracker_namespace(org, qa)
    not_a_tracker = ValidationError(
        f"{qa} is not a tracker namespace of {org} — register its source first "
        "(tracker.source.add)",
        code="NOT_A_TRACKER_NAMESPACE",
    )
    if target is None:
        raise not_a_tracker
    if not new or await row_in_scope(org, qa, Role.ADMIN):
        return target
    if await row_in_scope(org, qa, Role.VIEWER, hides_answer=False):
        raise AuthInsufficientError(
            f"linking {qa} needs an admin of it: it is not among this repository's stored "
            "links (a link from the deployment's map counts as new)"
        )
    raise not_a_tracker
