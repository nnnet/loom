"""code.branch.diff: how two indexed branches of a repository differ, tip to tip."""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, Field

from server.code.api.models_common import _CodeIdentity


class CodeBranchDiffInput(_CodeIdentity):
    """The files, then the definitions, that `namespace` has and `against` lacks or holds
    differently: both branches' indexed heads compared tip to tip, files by blob. Both
    namespaces must be readable; an unreadable one refuses the call."""

    against: str = Field(
        min_length=1,
        max_length=200,
        description="The namespace to compare `namespace` against, usually the trunk's.",
    )
    path_prefix: str = Field(
        default="",
        max_length=500,
        description="Compare only the paths under this prefix; '' compares every indexed path.",
    )
    overlaps: bool = Field(
        default=False,
        description=(
            "Also name the other readable namespaces of this repository that change the "
            "same definitions against the same base."
        ),
    )
    limit: int = Field(
        default=100,
        ge=1,
        le=500,
        description="At most this many rows in each list of the answer (1..500).",
    )


class BranchDiffDefinition(BaseModel):
    path: str
    qualified_name: str
    kind: str
    # added | removed | changed, seen from `namespace`: an added definition is one
    # `namespace` has and `against` lacks.
    change: str
    # For a changed definition, what differs: `signature`, `size` (the line span's
    # length) and `body` (its text, compared through the content hashes of the chunks
    # tagged with it). A definition that only moved down the file because lines were
    # added above it is not changed; `definitions_moved` counts those.
    reasons: list[str] = Field(default_factory=list)
    # The span and signature on `namespace`'s side (0 and '' for a removed definition).
    start_line: int = 0
    end_line: int = 0
    signature: str = ""
    # The span and signature on `against`'s side (0 and '' for an added definition).
    base_start_line: int = 0
    base_end_line: int = 0
    base_signature: str = ""


class BranchDiffSide(BaseModel):
    namespace: str
    # The branch the namespace indexes ('' when the entry is not configured on this process).
    git_branch: str = ""
    # The indexed head the rows were read at.
    git_head: str


class BranchDiffOverlap(BaseModel):
    """One other namespace of the repository that changes some of the same definitions."""

    namespace: str
    git_branch: str = ""
    git_head: str
    # Each definition both namespaces change against `against`: path, qualified_name,
    # kind, `change` here and `change_there`.
    definitions: list[dict[str, Any]] = Field(default_factory=list)
    definitions_total: int = 0


class BranchDiffDivergence(BaseModel):
    """Where the two indexed heads stand in the repository's git mirror."""

    # `known`, or `unknown` with `reason` (no mirror on this process, a head the mirror
    # lacks, a git read that failed or ran out of time).
    state: str = "unknown"
    # The best common ancestor of the two heads.
    merge_base: str = ""
    # Commits `head` has that `base` lacks, and commits `base` has that `head` lacks.
    ahead: int = 0
    behind: int = 0
    reason: str = ""


class CodeBranchDiffOutput(BaseModel):
    # What the answer compares, in words: the two indexed heads, tip to tip. It is not
    # a merge-base diff and does not say what a merge would do.
    compares: str = ""
    # `namespace`'s side, then `against`'s: each head is the commit pinned for every row below.
    head: BranchDiffSide | None = None
    base: BranchDiffSide | None = None
    # The two heads' merge-base and how far each is from it, so a removal can be read as
    # this branch removing a path or the trunk adding it after the fork.
    divergence: BranchDiffDivergence | None = None
    # False when a head moves, the reads disagree, or a checked row shows an unfinished publish.
    # True reports agreement of the available checks. Retry an unstable result when ingest settles.
    heads_stable: bool = True
    # Paths `namespace` has and `against` lacks, removed paths the other way round, and
    # paths both have with a different blob; each list is sorted and cut at `limit`.
    files_added: list[str] = Field(default_factory=list)
    files_removed: list[str] = Field(default_factory=list)
    files_changed: list[str] = Field(default_factory=list)
    files_added_total: int = 0
    files_removed_total: int = 0
    files_changed_total: int = 0
    # The definitions (tree-sitter tier) on the added, removed and changed paths that one
    # side has and the other lacks or holds with another signature, span length or text,
    # by path, start line, then name and kind, cut at `limit`.
    definitions: list[BranchDiffDefinition] = Field(default_factory=list)
    definitions_total: int = 0
    # Definitions whose only difference is their start line.
    definitions_moved: int = 0
    # False when more paths differ than the definition read covers; the definitions
    # listed are those of the first paths in order. Narrow with `path_prefix`.
    definitions_complete: bool = True
    # True when any list above was cut at `limit`.
    truncated: bool = False
    # With `overlaps`: the other readable namespaces of the repository that change a
    # definition `namespace` changes, against the same `against`.
    overlaps: list[BranchDiffOverlap] = Field(default_factory=list)
    # Namespaces the overlap read left out, each {namespace, reason}: `not_readable`,
    # `not_indexed` or `over_cap`.
    overlaps_skipped: list[dict[str, str]] = Field(default_factory=list)
    # Provenance and freshness of `namespace`'s index (branch, commit, lag_commits, stale).
    as_of: dict[str, Any] = Field(default_factory=dict)
    # The same for `against`'s index.
    against_as_of: dict[str, Any] = Field(default_factory=dict)
