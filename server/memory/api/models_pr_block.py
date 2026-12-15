"""Wire models of `decision.pr_block`: a pull request's Loom decisions block."""

from __future__ import annotations

from typing import Annotated, Final, Literal

from pydantic import BaseModel, Field

from server.code.domain.run_links import PR_NUMBER_MAX
from server.memory.domain.pr_block import MAX_BODY_CHARS, Stage
from server.memory.domain.pr_block_select import ELSEWHERE_PRS_MAX, RemovedWhy, RunsFrom
from server.tasks.domain.repo_ref import REF_MAX
from server.tasks.domain.run_states import BRANCH_CHARS

PR_FILES_MAX: Final = 3_000  # not a setting: the changed paths a client sends
PR_BLOCK_NAMESPACES_MAX: Final = 10  # not a setting: the extra namespaces a call reads
PRIVATE_KEYS_MAX: Final = 10  # not a setting: the private keys an answer names

Forge = Literal["github", "forgejo", ""]


class DecisionPrBlockInput(BaseModel):
    """Render the Loom decisions block of a pull request's description: the current
    decisions of the runs linked to the PR that the caller may read, spliced into `body`.
    Nothing is stored; the caller writes the description to the forge."""

    org: str
    # The caller's namespace: where the run `run_id` names lives, and the caller's runs on
    # `branch`.
    namespace: str
    # The repository, `host/owner/name` or `repo:<id>`; default the request's X-Loom-Repo
    # header.
    repo: str = Field(default="", max_length=REF_MAX)
    # The PR's number; 0 before the PR exists.
    pr_number: int = Field(default=0, ge=0, le=PR_NUMBER_MAX)
    # A run whose decisions go in; default the run the X-Loom-Run-Id header claims.
    run_id: str = Field(default="", max_length=128)
    # The PR's head branch: the caller's runs on it are read when no run is linked or named.
    branch: str = Field(default="", max_length=BRANCH_CHARS)
    # The PR's changed paths, at most 3,000; empty reads a merged PR's stored files.
    pr_files: list[Annotated[str, Field(min_length=1, max_length=1024)]] = Field(
        default_factory=list, max_length=PR_FILES_MAX
    )
    # False when `pr_files` may miss some of the PR's changed paths: a decision whose files
    # miss them is then placed by link order, never given to another PR of the run.
    pr_files_complete: bool = True
    # The PR description; when sent, the answer splices the block into it and returns it.
    body: str | None = Field(default=None, max_length=MAX_BODY_CHARS)
    # Up to 10 more namespaces whose decisions of these runs go in; unreadable ones are
    # skipped.
    namespaces: list[Annotated[str, Field(min_length=1, max_length=256)]] = Field(
        default_factory=list, max_length=PR_BLOCK_NAMESPACES_MAX
    )


class PrBlockDecision(BaseModel):
    # The decision's key, decision:<16 hex>.
    key: str
    # The namespace it was read from.
    namespace: str
    # decided, or proposed (undecided).
    stage: Stage
    # Its outcome on one line, cut at 100 characters, credentials masked.
    line: str


class PrBlockRemoved(BaseModel):
    # The key of a decision the sent block shows that the new block leaves out.
    key: str
    # Its line as the sent block shows it.
    line: str
    # Why it leaves: superseded, retired (withdrawn), expired, or private (now kept private).
    why: RemovedWhy
    # The superseding decision's line when the caller may read it and it is public; else "".
    successor_line: str = ""


class PrBlockElsewhere(BaseModel):
    # Decisions of these runs that belong to the runs' other PRs.
    count: int = 0
    # Those PRs' numbers, ascending, at most 10.
    prs: list[int] = Field(default_factory=list, max_length=ELSEWHERE_PRS_MAX)


class PrBlockKey(BaseModel):
    # A decision's key, decision:<16 hex>.
    key: str
    # The namespace holding it.
    namespace: str


class PrBlockWithheld(BaseModel):
    # Decisions kept for one person, session or branch.
    private: int = 0
    # Decisions of sensitivity medium or high.
    sensitive: int = 0
    # The first 10 decisions kept for a person, session or branch, for apply-everywhere.
    private_keys: list[PrBlockKey] = Field(default_factory=list, max_length=PRIVATE_KEYS_MAX)


class PrBlockNotCurrent(BaseModel):
    # With no decision to show: the runs' decisions superseded since.
    superseded: int = 0
    # With no decision to show: the runs' decisions withdrawn (deleted) since.
    retired: int = 0
    # With no decision to show: the runs' decisions expired since.
    expired: int = 0


class DecisionPrBlockOutput(BaseModel):
    # The block; "" when there is nothing to show and the sent body holds no block.
    block: str = ""
    # The block's hash (its marker's sha256=); "" for no block.
    hash: str = ""
    # The hash the same call answers from the PR's linked runs and `run_id` alone: what an
    # offer compares and stores.
    offer_hash: str = ""
    # The block as reviewers read it, plain text, every decision expanded.
    preview: str = ""
    # The sent body with the block spliced in; null when no body was sent.
    body: str | None = None
    # The spliced body differs from the sent one.
    changed: bool = False
    # Characters of the sent body outside its block; 0 when no body was sent.
    body_chars: int = 0
    # The current decisions the block shows, in its order; a sent entry kept word for word
    # because no read resolved it is not listed.
    decisions: list[PrBlockDecision] = Field(default_factory=list)
    # Shown decisions the sent block's marker does not name.
    added: list[PrBlockDecision] = Field(default_factory=list)
    # Decisions the sent block's marker names that the block leaves out, with why.
    removed: list[PrBlockRemoved] = Field(default_factory=list)
    # Readable public decisions past the 10 shown, or past the description's length.
    more: int = 0
    # Decisions of these runs that belong to their other PRs.
    elsewhere: PrBlockElsewhere = Field(default_factory=PrBlockElsewhere)
    # Decisions kept private, by reason; also counted when already in the sent block.
    withheld: PrBlockWithheld = Field(default_factory=PrBlockWithheld)
    # With no decision to show, why the runs' decisions are not current.
    not_current: PrBlockNotCurrent = Field(default_factory=PrBlockNotCurrent)
    # Credential-shaped spans the block shows as [redacted].
    redacted: int = 0
    # The runs read, in the order found.
    runs: list[str] = Field(default_factory=list)
    # How each of `runs` was found, index for index: linked, run, block or branch.
    runs_from: list[RunsFrom] = Field(default_factory=list)
    # Text inside the sent block no longer matches its marker's hash.
    edited: bool = False
    # Where the repository's PRs live: github, forgejo, or "" when not known.
    forge: Forge = ""
    # Parts the call could not read or do, which a client never offers or applies.
    degraded: list[str] = Field(default_factory=list)
    # Request fields not applied: `run_id` when it names a run the server keeps for itself.
    ignored_args: list[str] = Field(default_factory=list)
