"""Repositories: code.repos and the code.repo.* self-service admin ops."""

from __future__ import annotations

from typing import Annotated, Literal

from pydantic import BaseModel, Field, field_validator

from server.code.api.models_common import _CodeIdentity
from server.code.api.models_status import CodeTierHealth
from server.code.domain.index.repo_documents import BodyMarks
from server.core.naming import NAMESPACE_MAX_LEN
from server.erasure.api.erasure import NAMESPACE_LIST_MAX
from server.operations.read_projection import ProjectedRow
from server.settings.catalog import GIT_PROXY_IDENTITY

# An empty `git_proxy_identity` (the deployment's default) or one identity.
_GIT_PROXY_IDENTITY_OR_EMPTY = f"^(?:{GIT_PROXY_IDENTITY.pattern})?$"

# ============================================================
# code.repos — readable repositories and permitted access metadata
# ============================================================


class CodeReposInput(_CodeIdentity):
    """List readable repositories and permitted request-only or adoption metadata.

    Each row names its organization. Rows with readable=False expose namespace
    metadata without populated index counts or watermarks; other inaccessible
    entries are omitted.
    """

    # A caller standing in one checkout (the plugin's code shunt, from the origin
    # remote) names it, and the answer is that repository's entries only — one status
    # read instead of one per configured repository. Matched as owner/name,
    # case-insensitive, with a URL, `.git` or trailing slash tolerated. Empty keeps the
    # full listing.
    repo: str = Field(default="", max_length=256)
    # The checkout's remotes as ordered candidates (origin, upstream, then the rest;
    # each owner/name or a URL, as `repo`). The first candidate with an indexed entry
    # the caller reads wins; when none has one, a candidate that is a GitHub fork is
    # retried as its parent, then its source. GitHub is asked only about a candidate
    # that names it (a github.com URL or `github.com/owner/name`, not a bare owner/name),
    # and only with LOOM_CODE_FORK_UPSTREAM_LOOKUP_ENABLED on. The answer rows then say
    # how they matched (`matched_via`).
    repos: list[str] = Field(default_factory=list, max_length=8)
    # The output fields the caller reads (a whitelist resolved against the row model; an
    # unknown name is a 422); unset, every field. `namespace`, `tier_health`, `groups`,
    # `default_branch` and `documents` are always returned. Every list operation is projectable.
    fields: list[str] | None = None

    @field_validator("repos")
    @classmethod
    def _repos_bounded(cls, v: list[str]) -> list[str]:
        if any(len(str(r)) > 256 for r in v):
            raise ValueError("each repos entry is at most 256 characters")
        return v


class CodeRepoDocuments(BaseModel):
    """A repository's Markdown files as documents: the option, where the documents are
    and what the last ingest pass left."""

    # Whether the ingest pass keeps one document a selected Markdown file.
    enabled: bool = False
    # The globs, relative to the repository root, that select the files.
    paths: list[str] = Field(default_factory=list)
    # The template of each document's link; '' writes documents with no link.
    link_template: str = ""
    # The namespace the documents are in: the repository's trunk code namespace.
    # `knowledge.search` reads them with this namespace in `namespaces`.
    namespace: str = ""
    # How many file documents the last pass that brought the tree over left.
    count: int = 0
    # The commit the documents were brought to; '' before the first such pass, and
    # while the option is off.
    head: str = ""
    # Selected files that are not documents because the repository selects more than
    # the deployment's bound on one source's documents, counted from the end of the
    # path order.
    left_out: int = 0
    # Whether names written as code in the documents this repository scopes become
    # anchors (automatic anchors).
    auto_anchors: bool = True
    # The globs of the documents whose names written as code never become anchors, matched
    # against a repository file's path, else the document's address.
    auto_anchor_exclude: list[str] = Field(default_factory=list)
    # How a body-only change of the code marks a section: `demote` ranks it below fresh
    # ones, `label` lists and labels it and sorts it last.
    body_marks: BodyMarks = "demote"
    # The id in the addresses of the repository's documents (`repo-doc:<repo_id>:<path>`).
    repo_id: str = ""
    # Whether code.repo.set_documents admits you on the trunk (admin there by a grant or
    # your token, or a server with auth off).
    can_enable: bool = False
    # While the option is off: what turning it on does and who can, worded for the person
    # (show it as it is); '' while it is on, and with no `repo_id` (it cannot be turned on).
    notice: str = ""
    # What turning the option on does, worded for the person who decides.
    enable_effects: str = ""


class CodeRepoSummary(ProjectedRow):
    org: str
    namespace: str
    repo: str
    # The repository as one key with its host (`github.com/owner/name`,
    # `git.example.com/team/app`): `repo_key` of the entry's name and remote. `repo` alone
    # does not say the host of an entry the operator named `owner/name`, so a client
    # compares this with a checkout's remote to tell the entry from a namesake on another
    # host. Empty on a row the caller may not read.
    repo_key: str = ""
    branch: str
    # The repository's default branch as its remote names it (the mirror's HEAD); '' when
    # this host keeps no mirror of it, and on a row the caller may not read. The same on
    # every branch row of one repository. The code hook falls back to this branch's index
    # for a checkout branch that has none of its own.
    default_branch: str = ""
    git_head: str = ""
    clone_head: str = ""
    clone_fetched_at: str = ""  # The mirror's last fetch
    fetch_overdue: bool = False  # As code.index_status reports it
    fast_tier_lag: int = -1
    scip_lag: int = -1  # the entry's own compiler tier
    scip_py_lag: int = -1
    scip_producer: str = ""  # which tier scip_lag is: clang | typescript | go | python | jvm
    # Each tier's last recorded outcome, as code.index_status reports it
    tier_health: list[CodeTierHealth] = Field(default_factory=list)
    indexed_at: str = ""  # git_head watermark's updated_at
    last_refresh_at: str = ""
    counts: dict[str, int] = Field(default_factory=dict)
    # Whether the caller may read code; False rows expose permitted request-only or
    # adoption metadata without populated index counts or watermarks.
    readable: bool = True
    # How the namespace is joined and where the caller stands, so the Code view can
    # render Join / Request access / Cancel without a second call. `my_status` is read
    # from the caller's own rows (a delegated token's own too, not its creator's: what a
    # leave or a withdraw ends): `member` when a live grant exists there, `pending` when a
    # request is on file, else `none`.
    join_policy: str = "approval"
    # The access class for this row: "restricted" where its entry (a registry
    # access row winning over the configuration), the classification snapshot or
    # its directory row says so, else "standard". The Code view's pill reads
    # this, not the viewer's own standing — a maintainer of a restricted
    # repository is a member, and must still see "restricted".
    classification: str = ""
    my_status: str = "none"
    # The caller's role on the entry (`admin` = maintainer): its own grant's, else, for a
    # service account that inherits its creator's grants, the creator's on an entry that
    # is not restricted; a delegated token's, its creator's within the token's own claim,
    # as its gate admits it (`authz.delegated_role`). So the card knows who may add a
    # branch; where the entry came from (`config` = the operator's JSON, `registry` =
    # added from the page); and a registry entry's first-index progress: queued →
    # cloning → indexing → embedding → ready | error, with a JSON detail
    # ({done, total, files_per_s, eta} while indexing, {chunks, embedded,
    # embedding_coverage} while embedding, {reason} on error) the card renders. Empty
    # for an entry the operator indexed. `embedding` is the index built but the vector
    # leg still filling; `ready` is only written at LOOM_CODE_READY_EMBED_COVERAGE.
    my_role: str = ""
    # The repository groups holding this namespace (code.repo_group.list), in name order;
    # [] on a row the caller may not read.
    groups: list[str] = Field(default_factory=list)
    source: str = "config"
    stage: str = ""
    stage_detail: str = ""
    # Who builds the index: `local` (this deployment) or `external` (another Loom instance
    # ships it; this deployment keeps no mirror of the repository).
    indexer: str = "local"
    # The same coverage triple as code.index_status.
    chunks_total: int = 0
    chunks_embedded: int = 0
    embedding_coverage: float = 1.0
    # embedding_coverage >= LOOM_CODE_READY_EMBED_COVERAGE: the vector leg answers
    # code.search. The server's verdict, so a client never copies the threshold.
    searchable: bool = True
    # Whether ANY active admin grant exists on the entry — the only signal that says
    # "ownerless, adopt it". `readable=False` does not mean that: a restricted entry is
    # unreadable to its own maintainer when the sign-in token does not name it.
    # Fail-open to True when the grants read fails (never offer adopt on a guess).
    has_maintainer: bool = True
    # Why an unreadable row was refused, only as much as the join/request buttons
    # already reveal: `token_scope` (restricted; the caller holds a live grant but this
    # token does not name the namespace — re-sign-in with a token that does),
    # `not_member` (no grant; join or request), `closed` (otherwise). Empty on a
    # readable row, and where a grant read of the listing failed.
    unreadable_reason: str = ""
    # The namespace the repository's documents live in (its trunk branch's); the same on
    # every branch row of the repository.
    docs_namespace: str = ""
    # The repository's primary code namespace — its trunk branch's, the same on every
    # branch row (`code-clickhouse` for code-clickhouse-26-x). The repository's shared
    # file rules live there, under the repository's own access; the plugin's
    # file-context hook reads it beside the caller's namespace. Equal to
    # `docs_namespace` by construction (the documents live in the same place).
    primary_namespace: str = ""
    # The trackers this code namespace links, primary first ([] = none), on a row the
    # caller maintains; None (absent) otherwise — a restricted tracker's name is not
    # said to a reader.
    bound_trackers: list[str] | None = None
    # The repository's Markdown files as documents (`code.repo.set_documents`), the same
    # on every branch row; None (absent) on a row the caller may not read, and on a
    # branch row whose trunk the caller may not read.
    documents: CodeRepoDocuments | None = None
    # Set only when the call named `repos` candidates. `candidate` = the row's
    # repository is one of them; `fork_of` = a candidate is a GitHub fork of the row's
    # repository. `checkout_slug` is the candidate (lower-case owner/name) that led to
    # the row.
    matched_via: str | None = None
    checkout_slug: str | None = None


class CodeReposOutput(BaseModel):
    # Readable entries and permitted request-only or adoption metadata, narrowed to
    # the `repo` / `repos` match when either was given; [] when none.
    repos: list[CodeRepoSummary]
    # Whether this deployment adds and retires repositories from the page
    # (LOOM_CODE_SELF_SERVICE_ENABLED). Off: `code.repo.add` refuses with SELF_SERVICE_OFF,
    # and `code.repo.remove` refuses an operator entry with REPO_FROM_CONFIG.
    self_service: bool = True


class CodeRepoAddInput(BaseModel):
    """Add a repository's branch as a new read-only index. Any signed-in person of the
    org may; they become its first maintainer. The remote must answer `git ls-remote`
    for the branch with the token given (or none, for a public repository) before
    anything is written."""

    org: str
    repo: str = Field(..., description="GitHub owner/name or an HTTPS/SSH Git URL.")
    # Blank asks the remote for its symbolic default branch.
    branch: str = ""
    # `open`: any org member joins at once; `approval`: a maintainer approves each
    # request. A `restricted` repository is registered as `approval`, or `closed` when
    # its name is taken back from a closed one.
    join_policy: Literal["open", "approval"] = "open"
    # `standard` or `restricted` (a reader needs an approved grant and a token that
    # names the namespace). A name taken back from a soft-deleted restricted row stays
    # `restricted`.
    classification: Literal["standard", "restricted"] = "standard"
    access_token: str = Field(
        "", description="Token for a private HTTPS remote; stored encrypted, never returned."
    )
    git_proxy_identity: str = Field(
        "",
        pattern=_GIT_PROXY_IDENTITY_OR_EMPTY,
        description=(
            "The user name this repository's git presents to the deployment's git proxy; "
            "only a platform admin may set it. Default '': the deployment's default identity."
        ),
    )
    # Path prefixes to index (`src/`, `lib/`); blank entries are dropped, [] indexes the
    # whole tree.
    path_prefixes: list[str] = Field(default_factory=list)
    # Globs never indexed for this repository (`vendor/`, `*.generated.go`); [] keeps the
    # deployment's default exclude list.
    exclude: list[str] = Field(default_factory=list)
    # Refuse generated content (Go's `// Code generated … DO NOT EDIT.` header, the
    # `@generated` marker, the repository's `.gitattributes` linguist rules) — on unless
    # the maintainer says otherwise
    exclude_generated: bool = True
    # The compiler tier's producer; "" infers it from the tree's manifests (go.mod → go,
    # tsconfig / package.json → typescript, a root CMakeLists.txt → clang, pyproject →
    # python)
    scip_producer: Literal["", "go", "typescript", "clang", "python"] = ""
    # More branches chosen at add time, each its own index sharing the mirror and
    # inheriting rule, token, git proxy identity and paths; per-branch refusals come
    # back in `skipped`, never undoing the ones registered.
    branches: list[str] = Field(default_factory=list, max_length=12)


class CodeRepoRemoteBranchesInput(BaseModel):
    """What a Git remote shows before anything is written — every branch with
    its head, the default branch, the ones that look like release branches, and the ones
    indexed here already — so the add dialog offers a choice instead of one text field.
    The token, if any, is used for this one read and not stored."""

    org: str = Field(..., description="The org adding the repository.")
    repo: str = Field(..., description="GitHub owner/name or an HTTPS/SSH Git URL.")
    access_token: str = Field("", description="Token for a private HTTPS remote; used once.")
    git_proxy_identity: str = Field(
        "",
        pattern=_GIT_PROXY_IDENTITY_OR_EMPTY,
        description=(
            "The user name this read presents to the deployment's git proxy; only a "
            "platform admin may set it. Default '': the deployment's default identity."
        ),
    )
    # a repository can have thousands of heads (ClickHouse has ~16,000)
    query: str = Field(
        "", max_length=200, description="Case-insensitive substring of the branch name to match."
    )
    limit: int = Field(
        60, ge=1, le=500, description="How many matching branches to return (default 60)."
    )


class CodeRepoRemoteBranchesOutput(BaseModel):
    org: str
    # Stable repository identity. GitHub keeps owner/name; other hosts include the host.
    repo: str
    remote: str = ""
    provider: str = "git"
    warnings: list[str] = Field(default_factory=list)
    # The branch the remote reports as its default.
    default_branch: str = ""
    # [{name, sha}] — default first, then release-shaped, then the rest
    branches: list[dict[str, str]] = Field(default_factory=list)
    # release-shaped branches not indexed yet (26.8, release/1.2, stable-x)
    suggested: list[str] = Field(default_factory=list)
    # [{branch, namespace}] already indexed in this org
    indexed: list[dict[str, str]] = Field(default_factory=list)
    # how many more indexes the org may add (code_self_service_max_repos − active)
    cap: int = 0
    # `branches` is the first `limit` matches of `query` over `total`
    # heads (the default and the indexed ones always included); `truncated`
    # says a search is needed to see the rest
    total: int = 0
    # How many heads match `query` (all of them when it is empty).
    matched: int = 0
    # True when some matching heads are not in `branches`.
    truncated: bool = False
    # The filter as applied: trimmed and lower-cased; '' = no filter.
    query: str = ""


class CodeRepoAddBranchInput(BaseModel):
    """Index another branch of a repository the caller maintains. `namespace` is any
    existing index of that repository (the transport's ADMIN gate on it is who may
    call); the new index inherits the remote, token, prefixes, classification and join
    rule. It inherits the index's git proxy identity too, and where there is one only
    a platform admin may add the branch."""

    org: str
    namespace: str
    # The branch to index as a new namespace; it must exist on the remote.
    branch: str


class CodeRepoRemoveInput(BaseModel):
    """Retire a repository index. `confirm` must equal the namespace. The registry row and
    the directory row go inactive at once; what Loom stores in the namespace (its code_*
    rows and any memories and documents) is erased by a background saga, and copies an
    external trace backend holds stay until `erasure.request` with scope `namespace`; the
    bare mirror Loom made is deleted when no other branch of the repository uses it. An
    operator entry whose namespace is not a code namespace is refused
    (REPO_NAMESPACE_SHARED). An operator-configured entry is retired the same way and stays
    retired on every replica while the configuration still lists it, until the repository is
    added again; with self-service off it is refused (REPO_FROM_CONFIG)."""

    org: str
    namespace: str
    # Must equal `namespace`, or the call is refused with CONFIRM_REQUIRED.
    confirm: str = ""


class CodeRepoSetAccessInput(BaseModel):
    """A maintainer sets a repository's access — its classification (`standard` |
    `restricted`) and join policy (`open` | `approval` | `closed`). Widening a
    restricted index to standard needs `confirm` equal to the namespace. This op never
    sets a restricted index `open`."""

    org: str
    namespace: str
    # `standard` or `restricted` (case-insensitive); anything else is BAD_CLASSIFICATION.
    classification: str
    # `open`, `approval` or `closed` (case-insensitive); `open` with `restricted` is refused.
    join_policy: str
    # Must equal `namespace` when the call widens `restricted` to `standard`, which also
    # needs an admin grant of the caller's own there (a copy that does not come from one
    # of the repository's operator entries does not count); else unused.
    confirm: str = ""


class CodeRepoSetAccessOutput(BaseModel):
    org: str
    namespace: str
    # The repository's GitHub owner/name.
    repo: str
    # The classification as written (lower-cased).
    classification: str
    # The join policy as written (lower-cased).
    join_policy: str
    # The entry's classification before this call: `restricted` when either the
    # entry, as this process last read it, or its directory row said so.
    previous_classification: str
    # The directory row's join policy before this call (when it had none: `open` for a
    # public entry, else `approval`).
    previous_join_policy: str
    # True when the namespace's directory row got the new access too, a branch added
    # from the page with no row yet getting its first one; False for an operator entry
    # with no directory row.
    directory_updated: bool
    # every process re-reads the access row within this many seconds
    effective_within_s: int


class CodeRepoSetSourceInput(BaseModel):
    """A maintainer sets the trackers this repository reads (records of issues, PRs,
    tests and incidents registered with `tracker.source.add`), in order. The FIRST is
    the primary — its numbers are the repository's issue and PR numbers, so every lookup
    by number reads it; every linked tracker is searched. `[]` unlinks all."""

    org: str
    namespace: str
    # Tracker namespaces of this org, primary first (duplicates dropped; [] unlinks all); a new
    # link needs the tracker's admin.
    tracker_namespaces: list[str] = Field(max_length=8)


class CodeRepoSetSourceOutput(BaseModel):
    org: str
    namespace: str
    # the links as written (primary first)
    tracker_namespaces: list[str] = Field(default_factory=list)
    # The links before this call, primary first ([] = none).
    previous_tracker_namespaces: list[str] = Field(default_factory=list)
    # Seconds within which every process re-reads the links.
    effective_within_s: int
    # Linked trackers that do not list this repository (they read only the repositories
    # they name, so they answer nothing here), and the sentence that says so
    not_covering: list[str] = Field(default_factory=list)
    # One clause per `not_covering` tracker naming the repositories it reads, and one naming
    # the registered branches that read these links too; '' when neither.
    warning: str = ""


class CodeRepoSetDocumentsInput(BaseModel):
    """A maintainer turns a repository's Markdown files into documents, or off again.
    `namespace` is the repository's trunk code namespace, where the documents are
    written; `code.repos` names it in `documents.namespace`. The ingest pass then keeps
    one document a selected file, with the date of the commit that last changed it,
    and retires the document of a file that left the tree or the selection. Off
    retires the documents the pass wrote."""

    org: str
    namespace: str
    # True keeps one document for each selected Markdown file; false retires the
    # documents the pass wrote.
    enabled: bool
    # Globs relative to the repository root, at most 20; [] (the default) selects every
    # file whose name ends in `.md`. That default is the glob `**/*.md`: `**/` matches any run
    # of directories, `*` and `?` stay inside one path segment. Only Markdown files (`.md`,
    # `.markdown`) become documents.
    paths: list[str] = Field(default_factory=list, max_length=20)
    # The template of each document's link to the code host, an https URL with
    # `{branch}`, `{path}` and `{commit}` (the commit the file was read at), such as
    # `https://github.com/owner/name/blob/{commit}/{path}`. '' writes no link.
    link_template: str = Field(default="", max_length=2048)
    # Whether names written as code in the documents this repository scopes become
    # anchors, in its own documents and in every namespace's; None keeps the stored value.
    auto_anchors: bool | None = None
    # Globs, at most 20, of documents whose names written as code never become anchors,
    # matched against a repository file's path, else the document's address (such as
    # `CHANGELOG*` or `docs/adr/*`); their explicit anchors still hold. None keeps the
    # stored list; [] excludes none.
    auto_anchor_exclude: list[str] | None = Field(default=None, max_length=20)
    # How a body-only change of the code marks a section: `demote` ranks it below fresh
    # ones, `label` lists and labels it and sorts it last. None keeps the stored value.
    body_marks: BodyMarks | None = None


class CodeRepoSetDocumentsOutput(BaseModel):
    org: str
    namespace: str
    # The option as written.
    enabled: bool
    # The globs as stored.
    paths: list[str] = Field(default_factory=list)
    # The link template as stored; '' for none.
    link_template: str = ""
    # The option before this call; the defaults when it was never set.
    previous_enabled: bool = False
    # The globs before this call; the default when the option was never set.
    previous_paths: list[str] = Field(default_factory=list)
    # The link template before this call; '' when the option was never set.
    previous_link_template: str = ""
    # The automatic-anchor switch as stored, and before this call.
    auto_anchors: bool = True
    previous_auto_anchors: bool = True
    # The exclusion globs as stored, and before this call.
    auto_anchor_exclude: list[str] = Field(default_factory=list)
    previous_auto_anchor_exclude: list[str] = Field(default_factory=list)
    # How a body-only change marks a section, as stored and before this call.
    body_marks: BodyMarks = "demote"
    previous_body_marks: BodyMarks = "demote"


class CodeRepoRemoveOutput(BaseModel):
    org: str
    namespace: str
    # The retired index's GitHub owner/name.
    repo: str
    # The branch the retired index followed.
    branch: str
    # True when the registry row went inactive by this call, or an operator entry's
    # retirement was recorded.
    registry_deactivated: bool
    # True when the namespace's directory row was deleted.
    directory_deactivated: bool
    # How many code tables keyed by the namespace the erasure saga purges.
    purged_tables: int
    # The erasure saga that purges them — follow it with erasure.status; erasure_recovery
    # resumes it.
    erasure_id: str = ""
    # True when the bare mirror was deleted because no other branch of the repository uses it.
    mirror_removed: bool = False
    # The document sources registered on the namespace (knowledge.source.add), now inactive
    # with their credentials cleared.
    sources_deactivated: list[str] = Field(default_factory=list)
    # True when a legal hold became active on the namespace during the removal: the
    # namespace stays with its held documents, everything else is erased; release the hold,
    # then delete the namespace with namespace.delete.
    namespace_under_legal_hold: bool = False


class CodeRepoRemoveAllInput(BaseModel):
    """Retire the listed `namespaces`, branches of one repository, in one call. `namespace`
    is any branch's index (the ADMIN gate is checked on it, then on each branch);
    `confirm` must equal the repository's name as `code.repos` lists it. A listed
    namespace that is not a branch of the repository, or that the caller does not
    administer, is reported in `refused` as NOT_A_REPO; an unlisted branch is left
    alone."""

    org: str
    # Any branch of the repository: the ADMIN check runs on it first, and when it is listed
    # it is retired last, so a retry still has its anchor.
    namespace: str
    # Must equal the repository (`owner/name`), or the call is refused with CONFIRM_REQUIRED.
    confirm: str = ""
    # The branch indexes to retire, as the confirmation named them; nothing else is retired.
    # Each listed name is echoed in the answer and the audit row, so both are bounded, and
    # one erasure saga purges them all.
    namespaces: list[Annotated[str, Field(max_length=NAMESPACE_MAX_LEN)]] = Field(
        min_length=1, max_length=NAMESPACE_LIST_MAX
    )


class CodeRepoRemoveRefused(BaseModel):
    # The branch's index that was not retired.
    namespace: str
    # The branch the index followed; '' for a namespace that is no branch of the repository.
    branch: str
    # The error code a single `code.repo.remove` would have answered (REPO_FROM_CONFIG, ...).
    code: str
    # Why, for a person: a refusal's own message, a generic one for an internal error, or
    # "retired, and not erased" for a branch left unlisted with its rows to erase.
    message: str
    # True for a branch retired and not erased: it is no longer listed, so a retry cannot
    # reach it, and its rows wait for `erasure.request`. False: still listed, to retry.
    retired: bool = False


class CodeRepoRemoveAllOutput(BaseModel):
    org: str
    # The retired repository's owner/name.
    repo: str
    # One entry per retired branch, as `code.repo.remove` answers it.
    removed: list[CodeRepoRemoveOutput] = Field(default_factory=list)
    # The listed namespaces that were not retired, or retired and not erased (`retired`),
    # with why.
    refused: list[CodeRepoRemoveRefused] = Field(default_factory=list)


class CodeRepoAddOutput(BaseModel):
    org: str
    namespace: str
    # Stable repository identity. GitHub keeps owner/name; other hosts include the host.
    repo: str
    remote: str = ""
    provider: str = "git"
    # The branch the new index follows.
    branch: str
    # The join policy as registered (`approval` for a restricted repository, `closed` for
    # a branch of a closed one or a name taken back from a closed one).
    join_policy: str
    # The classification as registered: `standard` or `restricted`.
    classification: str
    # queued at creation; the worker moves it (see CodeRepoSummary.stage)
    index_stage: str = ""
    # `admin` when the caller became the index's first maintainer (a delegated token: the
    # account that created it did); '' for a caller with no subject.
    my_role: str = "admin"
    # The branch head SHA the remote answered with at add time.
    remote_head: str = ""
    # The other branches registered in the same call ({branch, namespace, remote_head})
    also: list[dict[str, str]] = Field(default_factory=list)
    # The extra branches refused, per branch {branch, reason}; the others stay registered.
    skipped: list[dict[str, str]] = Field(default_factory=list)
