"""The built-in record schema a decision is written under: its name and its fields."""

from __future__ import annotations

import re
from collections.abc import Collection
from typing import Any, Final, Literal

from server.memory.domain.record_identity import KEY_HEX

SCHEMA_NAME = "decision"

# The tags a decision's memory row carries: its marker, and after decision.outcome the
# outcome-known mark and its success or failure.
DECISION_TAG = "decision"
# A rule a reader must see in full: a ban, an invariant, a stated limit (a diet, an
# allergy).
CONSTRAINT_TAG = "constraint"
OUTCOME_KNOWN_TAG = "decision:outcome-known"
SUCCESS_TAG = "decision:success"
FAILURE_TAG = "decision:failure"
# The tag on a decision row whose source document no longer says what it says;
# memory.for_file prints it beside the row's pin marker.
SOURCE_CHANGED_TAG = "source-changed"
# The tag on a decision recorded as proposed (put forward, not yet chosen or built); its
# statement reads "Proposed ..." instead of "Decided ...".
PROPOSED_TAG = "decision:proposed"
# The tag on a decision read back from a merged pull request's description.
PR_SOURCE_TAG: Final = "source-kind:pr_description"
# A decision's stage: chosen, or put forward and not yet chosen or built.
Stage = Literal["decided", "proposed"]
# A decision's memory key: `record_identity.canonical_record_key` over category and scenario.
DECISION_KEY: Final = re.compile(rf"{SCHEMA_NAME}:[0-9a-f]{{{KEY_HEX}}}")


def is_decision_key(text: str) -> bool:
    """Whether `text` is a decision key exactly, lower-case hex."""
    return DECISION_KEY.fullmatch(text) is not None


def is_decision(memory_type: str, tags: Collection[str]) -> bool:
    """A row typed `decision`, or tagged so."""
    return memory_type == SCHEMA_NAME or DECISION_TAG in tags


def is_whole_row(memory_type: str, tags: Collection[str]) -> bool:
    """A decision or a constraint: read in full, never by its first sentence, so the
    pre-edit block prints it whole and a search excerpt serves it as stored."""
    return is_decision(memory_type, tags) or CONSTRAINT_TAG in tags


# category + scenario identify a decision: re-deciding the same scenario supersedes the
# earlier record (history keeps it), which is what "what is our current decision on X"
# needs; precedent search still sees every decision row because memory.search reads the
# memory plane, not the record.
SCHEMA_FIELDS: list[dict[str, Any]] = [
    {
        "name": "category",
        "type": "string",
        "required": True,
        "identity": True,
        "description": "Decision class, e.g. vendor_selection, deploy, triage.",
    },
    {
        "name": "scenario",
        "type": "string",
        "required": True,
        "identity": True,
        "description": "What was being decided, as the deciding agent framed it.",
    },
    {
        "name": "reasoning",
        "type": "string",
        "required": True,
        "description": "Why this outcome — the rationale as stated at decision time.",
    },
    {
        "name": "outcome",
        "type": "string",
        "required": True,
        "description": "The verdict: what was chosen or done.",
    },
    {
        "name": "alternatives",
        "type": "string",
        "description": "Options considered and not chosen, newline-separated.",
    },
    {
        "name": "confidence",
        "type": "number",
        "description": "Decider's confidence in the outcome, 0..1.",
    },
    {"name": "decision_maker", "type": "string", "description": "Agent or person who decided."},
    {
        "name": "run_id",
        "type": "string",
        "description": "The run (run.begin) in which the decision was made.",
    },
    {
        "name": "realized_outcome",
        "type": "string",
        "description": "What actually happened, written later by decision.outcome.",
    },
    {
        "name": "success",
        "type": "boolean",
        "description": "Whether the realized outcome matched the intent.",
    },
    # Optional only from here on: `ensure_schema` adds these to a namespace's active schema,
    # and a build that predates them writes records without them.
    {
        "name": "answered_via",
        "type": "string",
        "description": "How the answer came: dashboard, cli, in_session, mcp, agent_http or http.",
    },
    {
        "name": "addressed_to",
        "type": "string",
        "description": "The person the question was for, human:…; empty when for anyone.",
    },
    {
        "name": "question_id",
        "type": "string",
        "description": "The question task this decision answers.",
    },
]
