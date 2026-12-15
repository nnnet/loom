"""The kinds of thing that wait for a person's decision, in the order a worklist lists
them, and what one worklist read found."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import asdict, dataclass
from datetime import datetime
from typing import Any, Literal

from server.knowledge.domain.drafts import OpenDraft
from server.memory.domain.definitions import CURATOR_DRAFT_KIND

# The roles a kind may be listed at, lowest first; a caller lists a kind whose role is
# not above its own.
LISTING_ROLES: tuple[str, ...] = ("viewer", "writer", "admin")


@dataclass(frozen=True)
class Kind:
    kind: str
    # Why a row of this kind waits.
    reason: str
    # The op that settles a row of this kind, and the role it takes.
    settle_op: str
    settle_role: str
    # True for a kind of live memory rows, which the ranking statement lists; a kind
    # that is not one is read by its lister (`server.memory.app.worklist.LISTERS`).
    row: bool = True
    # The lowest role that may list the kind: one of `LISTING_ROLES`.
    listing_role: str = "viewer"
    # Raised when the kind's predicate changes. Not on the wire.
    rule_version: int = 1


# The kind of the served facts whose cited document changed or is gone. Its rows are not
# found by a predicate over the row: the citing rule names them
# (`server.memory.app.curator_citing.stale_citing`), and the ranking statement lists
# those ids.
EVIDENCE_CHANGED = "evidence_changed"
# The kind of the document sections with an open mark, listed by the knowledge plane.
STALE_SECTION = "stale_section"
# The kind of the rows that rest on a memory that changed after they were written or last
# confirmed (`server.memory.app.upstream_worklist`): one entry a row and edge.
UPSTREAM_CHANGED = "upstream_changed"
# The kind of the agents' document drafts waiting for a person, listed by the knowledge
# plane.
DOCUMENT_DRAFT = "document_draft"

# Who else settles a kind whose settling op the owner rule lists (`agents.OWNER_OPS`):
# the agent is admitted by that rule, not by a role, so `settle_role` does not name it.
OWNER_SETTLES = "in an agent's own namespace that agent settles it too"

# One entry per kind, in the order every answer keeps: what is served wrong first, then
# what waits unserved. `server.memory.store.worklist.KIND_SQL` holds the predicate of
# each `row` kind but `EVIDENCE_CHANGED` under the same name, in the same order.
KINDS: tuple[Kind, ...] = (
    Kind(
        kind="conflict",
        reason=(
            "The row contradicts another live row of the namespace; both stay marked as "
            "conflicted until the pair is settled. An admin of the namespace settles it; "
            f"{OWNER_SETTLES}."
        ),
        settle_op="conflicts.resolve",
        settle_role="admin",
    ),
    Kind(
        kind="definition_dispute",
        reason=(
            "Two or more current definitions of one name in the namespace disagree and "
            "none is preferred, so a reader is served one of them or told to ask. A writer "
            "revises the definition that is wrong; an admin can instead record that both "
            "apply."
        ),
        settle_op="memory.update_by_id",
        settle_role="writer",
        row=False,
    ),
    Kind(
        kind="user_contradicted",
        reason=(
            "Two or more people said in coding sessions that were served this memory that "
            "it is wrong, and it still holds the text they saw. A writer revises it, which "
            "clears the mark; if it still holds, an admin dismisses the corrections with "
            "memory.user_corrections.dismiss."
        ),
        settle_op="memory.update_by_id",
        settle_role="writer",
        row=False,
    ),
    Kind(
        kind=EVIDENCE_CHANGED,
        reason=(
            "The fact cites a document whose title or text has changed since it was "
            "cited, or that was deleted. Read the document and save the fact's text, "
            "changed or not: the save stands behind the text as it is now."
        ),
        settle_op="memory.update_by_id",
        settle_role="writer",
    ),
    Kind(
        kind=UPSTREAM_CHANGED,
        reason=(
            "The memory rests on another through a depends_on or derived_from edge, and that "
            "memory was revised, superseded, retired or expired after this one was written "
            "or last confirmed. Read the change first. A writer settles the note on the edge "
            "by writing the edge again with memory.link, which settles it for every row at "
            "the memory's key; when the upstream was replaced at another key, point the edge "
            "at the replacement instead, since an edge left on the old key never raises a "
            "note again. Revising the memory (memory.update_by_id) or verifying it "
            "(memory.verify) also settles its note and leaves its edges where they are. The "
            "settle applies to the memory that rests on the change, never to the upstream."
        ),
        settle_op="memory.link",
        settle_role="writer",
        row=False,
    ),
    Kind(
        kind=STALE_SECTION,
        reason=(
            "A document section may no longer match what it describes: code it is anchored "
            "to changed, moved or went, or a document it was built from changed. A writer "
            "fixes the text where it is owned (knowledge.upsert; a repository document's "
            "file, which the mirror copies) or, after reading the change, confirms it with "
            "knowledge.update_metadata."
        ),
        settle_op="knowledge.update_metadata",
        settle_role="writer",
        row=False,
        listing_role="viewer",
    ),
    Kind(
        kind="report",
        reason=(
            "Someone reported that knowledge is missing, incorrect or outdated, and the "
            "report is open, taken or waits for evidence. A namespace admin takes it, then "
            "resolves it with the revision that corrected the target or dismisses it with "
            "a reason."
        ),
        settle_op="knowledge.reports.update",
        settle_role="admin",
        row=False,
        listing_role="admin",
    ),
    Kind(
        kind="stale_verification",
        reason=(
            "The row's verification went stale: its content changed after someone "
            "verified it, or its stored content hash cannot confirm the verification. "
            "Verifying it again stands behind the content as it is, and revoking "
            "withdraws the verification."
        ),
        settle_op="memory.verify",
        settle_role="writer",
    ),
    Kind(
        kind="review",
        reason=(
            "The item is under stewardship and its review needs a person: no review is "
            "recorded, the content changed since the last one, the last one asked for a "
            "correction or for evidence, the review ran out, or the item is unavailable. A "
            "signed-in person who can write the namespace records a review; an agent's "
            "token cannot. An unavailable item leaves the list when it is live again or an "
            "admin ends its stewardship."
        ),
        settle_op="stewardship.review",
        settle_role="writer",
        row=False,
    ),
    Kind(
        kind="proposal",
        reason=(
            "The row was written as a proposal and waits for a person to accept or reject "
            "it. An admin of the namespace decides it; in a namespace that is its writer's "
            "own, the writer keeps or drops a session memory it wrote. Its served count "
            "holds the reads of every live copy of its key; 0 means no read returned the "
            "key, and a read returns a proposal only when it asks for proposals."
        ),
        settle_op="memory.proposal_decide",
        settle_role="writer",
    ),
    Kind(
        kind=CURATOR_DRAFT_KIND,
        reason=(
            "The curator drafted an answer to a repeated question or to a missing-knowledge "
            "report from a shared document. It is a candidate, not a fact, and no reader "
            "is served it until an admin accepts or rejects it."
        ),
        settle_op="learnings.review",
        settle_role="admin",
        row=False,
        listing_role="admin",
    ),
    Kind(
        kind="skill_draft",
        reason=(
            "A saved revision of one of the namespace's skills is a draft: no reader is "
            "served it until an admin publishes it or sends it back."
        ),
        settle_op="skill.decide",
        settle_role="admin",
        row=False,
        listing_role="writer",
    ),
    Kind(
        kind=DOCUMENT_DRAFT,
        reason=(
            "An agent's edit to a published document, or its new document that replaces one, "
            "is held as a draft: readers get the published revision until a person with "
            "writer role publishes the draft, or rejects it with a note."
        ),
        settle_op="knowledge.draft_decide",
        settle_role="writer",
        row=False,
        listing_role="writer",
    ),
    Kind(
        kind="suite_draft",
        reason=(
            "An agent filed a draft case for the regression suite, and nobody has taken or "
            "dismissed it. A draft is in no revision of the suite until an admin publishes "
            "a case under its id; an admin who dismisses it ends the wait too."
        ),
        settle_op="knowledge.suites.publish",
        settle_role="admin",
        row=False,
        listing_role="admin",
    ),
    Kind(
        kind="question",
        reason=(
            "An agent asked a person a question and waits for the answer. A writer of the "
            "namespace answers it with question.answer, or dismisses it with task.cancel; "
            "the list holds the questions for the caller and for anyone."
        ),
        settle_op="question.answer",
        settle_role="writer",
        row=False,
        listing_role="viewer",
    ),
    Kind(
        kind="correction",
        reason=(
            "The correction stopped before it ended, or ended with a change plan that waits "
            "for review. A signed-in admin of the namespace who did not prepare the plan "
            "accepts it; the correction's opener or an admin rejects it, or cancels a "
            "correction that stopped."
        ),
        settle_op="knowledge.corrections.apply",
        settle_role="admin",
        row=False,
        listing_role="writer",
    ),
)

# The kinds that count a caller below admin only its own. A stored count is an admin's
# read, so `finding_history.shown_worklist` shows it to an admin alone.
OWN_BELOW_ADMIN: frozenset[str] = frozenset({"correction", "question"})

# What the served count holds, said once on every answer.
SERVED_COVERS = (
    "The served count holds retrieval reads by a named agent or consumer; it leaves out "
    "key lookups, dashboard and assistant reads, evaluation reads, benchmark runs and "
    "reads that name neither an agent nor a consumer."
)

# The newest runs of a key whose run rows one read looks for.
# not a setting: it bounds the run rows one call reads to 50 a listed key, and two
# deployments' numbers stay comparable
RUNS_EXAMINED = 50

# What a grade on an item says and which runs were graded, said once on every answer.
GRADED_COVERS = (
    "A grade is its run's: a failed run that was served this key does not show the key "
    f"caused the failure. Grades are read for the newest {RUNS_EXAMINED} runs of a key, "
    "and only for runs stored in this namespace."
)

# Whether the run numbers could be read. `recorded`: the deployment records read
# receipts and the read answered. `not_recorded`: it records none, and no read was
# made. `unavailable`: the read failed.
RunsEvidence = Literal["recorded", "not_recorded", "unavailable"]

# The target kinds stewardship addresses: an entry of another kind names no steward.
STEWARDED_KINDS = ("memory", "document")


def run_numbers(row: Mapping[str, Any] | None) -> dict[str, Any]:
    """The five run fields of an item, from its key's row of the run read. A key with no
    row was served to no run in the window. A readable run whose stored grade is neither
    `pass` nor `fail` is `ungraded`, so the grades sum to the readable runs; a run with
    no run row in the namespace takes no grade."""
    runs, examined, readable, passed, failed = (
        int((row or {}).get(name) or 0)
        for name in ("runs", "runs_examined", "runs_readable", "passed", "failed")
    )
    return {
        "runs": runs,
        "runs_examined": examined,
        "runs_readable": readable,
        "grades": {"pass": passed, "fail": failed, "ungraded": readable - passed - failed},
        "runs_sampled": examined < runs,
    }


@dataclass(frozen=True)
class Steward:
    """Who looks after one target: the named steward ('' for none), the account that
    should act ('' when nobody can) and the word for what keeps the steward from acting
    ('' when nothing does)."""

    steward: str = ""
    responsible: str = ""
    steward_problem: str = ""


@dataclass(frozen=True)
class Stewards:
    """What one stewardship derivation names: the steward of each target under
    stewardship, by `(target_kind, target_key, agent)` with a document's agent `-`, and
    the namespace's fallback steward with what keeps it from acting ('' for none)."""

    by_target: Mapping[tuple[str, str, str], Steward]
    fallback: str = ""
    fallback_problem: str = ""


def steward_fields(
    stewards: Stewards | None,
    target_kind: str,
    target_key: str,
    agent: str,
    *,
    shared: bool = True,
    any_agent: bool = False,
) -> dict[str, Any]:
    """The three steward fields of an item or an entry, by name. `None`: no one steward
    is known of a memory or a document, because no derivation was read, or because the
    target is a memory named by its key alone (`any_agent`) whose rows under different
    agents have different stewards. `''`: nobody is named, which is also the answer for a
    target stewardship does not address: another target kind, a memory row that is a
    user's or a session's (`shared` is False), or a target the derivation holds no
    steward for. A document is one target whatever agent names it."""
    unknown = {"steward": None, "responsible": None, "steward_problem": None}
    if target_kind not in STEWARDED_KINDS or not shared:
        return asdict(Steward())
    if stewards is None:
        return unknown
    if any_agent and target_kind == "memory":
        named = {
            steward
            for (kind, key, _), steward in stewards.by_target.items()
            if (kind, key) == (target_kind, target_key)
        }
        return unknown if len(named) > 1 else asdict(next(iter(named), Steward()))
    target = (target_kind, target_key, "-" if target_kind == "document" else agent)
    return asdict(stewards.by_target.get(target, Steward()))


@dataclass(frozen=True)
class Listed:
    """One waiting row under one kind, with its key's served reads over the window, the
    row's own all-time usage totals, its steward and the runs its key was served to."""

    kind: str
    memory_key: str
    memory_id: str
    version: int
    agent: str
    user_id: str
    session_id: str
    source_class: str
    sensitivity: str
    updated_at: datetime
    # Who verified the row and when, under any kind: '' and None when nobody did.
    verified_by: str
    verified_at: datetime | None
    served_count: int
    served_agents: int
    last_served_at: datetime | None
    used_count: int
    harm_count: int
    # Under `EVIDENCE_CHANGED`, the citing rule's code for the row's cited document:
    # `source_changed` or `source_gone`. '' under every other kind.
    state: str = ""
    # Who looks after the row (`steward_fields`).
    steward: str | None = ""
    responsible: str | None = ""
    steward_problem: str | None = ""
    # The runs the row's key was served to (`run_numbers`): all None unless the answer's
    # run evidence is `recorded`.
    runs: int | None = None
    runs_examined: int | None = None
    runs_readable: int | None = None
    grades: dict[str, int] | None = None
    runs_sampled: bool | None = None


@dataclass(frozen=True)
class Entry:
    """One waiting thing that is not a memory row. It holds no count and no value or
    text of the thing it names."""

    kind: str
    # What waits: `memory`, `document`, `definition`, `skill`, `suite`, `report`,
    # `correction` or `task`.
    target_kind: str
    target_key: str
    # '-' when the target has no agent.
    agent: str
    # The id the settling op takes; '' when the target is the address.
    ref: str
    # The revision that waits, for a target with numbered revisions; never a memory
    # version.
    revision: int | None
    # The kind's own state word.
    state: str
    # The short name a list shows.
    label: str
    waiting_since: datetime
    # Who looks after the target (`steward_fields`).
    steward: str | None = ""
    responsible: str | None = ""
    steward_problem: str | None = ""
    # Under `UPSTREAM_CHANGED` the rest of the dependent row's writer identity, the
    # edge's newest change as the wire lists it, how many rows at the upstream key changed
    # on the edge, and how many notes the upstream's change raises. None under every
    # other kind.
    user_id: str | None = None
    session_id: str | None = None
    upstream: Mapping[str, Any] | None = None
    upstream_changed_rows: int | None = None
    upstream_dependents_flagged: int | None = None
    # On a stale section, to a writer of the namespace: the document's open drafts, each
    # with the marks publishing it clears; None to another reader and on other kinds.
    open_drafts: tuple[OpenDraft, ...] | None = None


@dataclass(frozen=True)
class NotListed:
    """A kind that was not read for the caller: it has no total."""

    kind: str
    # `role`: the kind's listing role is above the caller's. `unavailable`: its read
    # failed.
    cause: str
    listing_role: str
    # The error code of a failed read; '' when the cause is the role.
    code: str


@dataclass(frozen=True)
class Caller:
    """Who reads the worklist: the highest of `LISTING_ROLES` the caller holds on the
    namespace, and the token's subject."""

    role: str
    subject: str


def may_list(kind: Kind, caller: Caller) -> bool:
    """Whether the caller's role reaches the kind's listing role."""
    return LISTING_ROLES.index(caller.role) >= LISTING_ROLES.index(kind.listing_role)


@dataclass(frozen=True)
class Counted:
    """One kind read for the caller, with its whole count. `capped`: the read stopped
    at a scan cap, so `total` is a floor. `groups`: under `UPSTREAM_CHANGED` the changed
    upstream keys with an open note, a floor too when capped; None under every other
    kind."""

    kind: Kind
    total: int
    capped: bool
    groups: int | None = None


@dataclass(frozen=True)
class Waiting:
    """One worklist read: the kinds read for the caller in table order, the memory rows
    and the other entries listed under the limit in that order, the kinds that were not
    read, the kind names the call gave that the table does not hold, the served reads
    the namespace recorded in the window, whether the run numbers could be read, and the
    namespace's fallback steward with what keeps it from acting ('' for none, None when
    no stewardship derivation was read)."""

    kinds: list[Counted]
    items: list[Listed]
    entries: list[Entry]
    not_listed: list[NotListed]
    unknown_kinds: list[str]
    served_total: int
    runs_evidence: RunsEvidence
    fallback_steward: str | None
    fallback_problem: str | None
