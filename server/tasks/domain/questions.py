"""The question task: the kind `question.ask` alone posts, the inbox it waits in, its brief,
how its status and an answer's choice read, and when an earlier decision settles it.

A question is posted by `question.ask` alone. Its brief and poster are never edited and it
is never moved to another inbox (`task.update`, `task.unblock`, `task.reopen` and
`task.reassign` refuse it), so every row version of a question holds the one brief it was
posted with: the computed `q_` columns of `loom.tasks` read it, and user erasure deletes the
task by it (`server.erasure.store.predicates.QUESTION_PEOPLE`).
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Final, Literal

from server.core.datetimes import to_naive_utc
from server.core.errors import ValidationError
from server.memory.domain.decision_provenance import PERSON_ANSWERED
from server.memory.domain.trust import fold_principal

# The `kind` of a question task. `task.create` refuses it.
QUESTION_KIND: Final = "question"
# Every question waits in an inbox whose name starts with this.
QUESTION_INBOX_PREFIX: Final = "questions-"
# The `created_by` of a default inbox `question.ask` registers. No token is this subject.
QUESTION_INBOX_CREATOR: Final = "process:question_inbox"
# The `owner_agent` of a default inbox: no agent pulls it, a person answers.
QUESTION_INBOX_AGENT: Final = "questions"
# The open questions one run may hold; the next ask is refused.
MAX_OPEN_PER_RUN: Final = 5  # not a setting: the documented limit `QUESTION_LIMIT` names
# The brief's shape; a brief of another version is not a question this build reads.
BRIEF_VERSION: Final = 1
# Choices that name no option: `other` takes the answer's own text.
RESERVED_CHOICES: Final = frozenset({"other", "recommended"})
# The precedents a brief and an answer name.
SHOWN_PRECEDENTS: Final = 3
# The actor of an answered question's `done` event and its row's `last_actor`: the
# answerer is named in the decision alone, so the task holds no answerer.
ANSWER_ACTOR: Final = "process:question_answer"
# What an answered question's `outcome` holds: the choice and the decision record version
# the answer wrote, never the answer's text, its note or who gave it. A settled question's
# holds SETTLED_OUTCOME_KEYS, naming the precedent's version.
ANSWER_OUTCOME_KEYS: Final = (
    "choice",
    "decision_key",
    "decision_namespace",
    "decision_record_id",
    "answered_via",
    "answered_at",
    "noted",
)
SETTLED_OUTCOME_KEYS: Final = (
    "settled_by_precedent",
    "decision_key",
    "decision_namespace",
    "decision_record_id",
    "similarity",
    "answered_via",
)
# The longest inbox name (`InboxRegisterInput.inbox`).
INBOX_MAX: Final = 128  # not a setting: the wire field's length; `_KEPT` derives from it
# The characters an inbox name takes (`InboxRegisterInput.inbox`), and those it refuses.
_INBOX_CHARS = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:-]*")
_REFUSED = re.compile(r"[^A-Za-z0-9._:-]")
# A hashed default inbox keeps this much of the namespace: prefix, the cut, '-' and 8 hex
# make INBOX_MAX.
_KEPT = INBOX_MAX - len(QUESTION_INBOX_PREFIX) - 1 - 8

QuestionStatus = Literal["settled_by_precedent", "open", "answered", "expired", "dismissed"]
_DISMISSED = frozenset({"cancelled", "wont_do", "failed"})


def is_question(task: Mapping[str, Any]) -> bool:
    """Whether the task row is a question."""
    return task.get("kind") == QUESTION_KIND


def default_inbox(namespace: str) -> str:
    """`questions-<namespace>`; past 128 characters, or with a character an inbox name
    refuses, `questions-<the first 109 characters, each refused one as '-'>-<8 hex of
    sha256(namespace)>`. A namespace spelled like a hashed name can map to the same inbox
    as another: the second to ask there is refused with QUESTION_INBOX_TAKEN."""
    name = QUESTION_INBOX_PREFIX + namespace
    if len(name) <= INBOX_MAX and _INBOX_CHARS.fullmatch(name):
        return name
    digest = hashlib.sha256(namespace.encode()).hexdigest()[:8]
    return f"{QUESTION_INBOX_PREFIX}{_REFUSED.sub('-', namespace[:_KEPT])}-{digest}"


def reserved_for_questions(inbox: str, namespace: str) -> bool:
    """Whether `inbox.register` refuses `inbox` as a new inbox of `namespace`: a name with
    the question prefix is the default question inbox of the namespace it spells, which
    only that namespace registers, so no namespace can take another's first."""
    return inbox.startswith(QUESTION_INBOX_PREFIX) and inbox != default_inbox(namespace)


def _norm(text: str) -> str:
    """Whitespace collapsed and case folded."""
    return " ".join(text.split()).casefold()


def derived_key(run_namespace: str, run_id: str, question: str, option_ids: Iterable[str]) -> str:
    """The idempotency key of a question asked without one: `q:` and 32 hex of sha256 over
    the run, the question with whitespace collapsed and case folded, and the sorted option
    ids, so the same question asked again by the same run finds the first."""
    joined = "\x1f".join((run_namespace, run_id, _norm(question), *sorted(option_ids)))
    return "q:" + hashlib.sha256(joined.encode()).hexdigest()[:32]


@dataclass(frozen=True, slots=True)
class Option:
    id: str
    label: str
    why: str = ""


@dataclass(frozen=True, slots=True)
class Brief:
    """A question's brief as `build_brief` writes it."""

    question: str
    context: str
    options: tuple[Option, ...]
    recommended: str
    recommended_reason: str
    links: Mapping[str, Any]
    run_id: str
    run_namespace: str
    # The run's person (`human:…`) the question is for; '' for anyone.
    addressed_to: str
    asked_via: str
    # References only: {memory_key, namespace, similarity}.
    precedents: tuple[Mapping[str, Any], ...]

    def option(self, option_id: str) -> Option | None:
        return next((o for o in self.options if o.id == option_id), None)


def build_brief(
    *,
    question: str,
    context: str,
    options: Sequence[Option],
    recommended: str,
    recommended_reason: str,
    links: Mapping[str, Any],
    run_id: str,
    run_namespace: str,
    addressed_to: str,
    asked_via: str,
    precedents: Sequence[Mapping[str, Any]] = (),
) -> dict[str, Any]:
    """The brief a question task stores. Precedents are named by key, namespace and
    similarity: their text stays in their decision."""
    return {
        "v": BRIEF_VERSION,
        "question": question,
        "context": context,
        "options": [{"id": o.id, "label": o.label, "why": o.why} for o in options],
        "recommended": recommended,
        "recommended_reason": recommended_reason,
        "links": dict(links),
        "run_id": run_id,
        "run_namespace": run_namespace,
        "addressed_to": addressed_to,
        "asked_via": asked_via,
        "precedents": [
            {
                "memory_key": str(p.get("memory_key") or ""),
                "namespace": str(p.get("namespace") or ""),
                "similarity": float(p.get("similarity") or 0.0),
            }
            for p in precedents
        ],
    }


def _text(raw: Mapping[str, Any], key: str) -> str:
    value = raw.get(key)
    return value if isinstance(value, str) else ""


def parse_brief(raw: Any) -> Brief | None:
    """The brief, or None unless it is version 1 with a question, 2 to 6 options, a
    recommended option among them, and the asking run."""
    if not isinstance(raw, Mapping) or raw.get("v") != BRIEF_VERSION:
        return None
    entries = raw.get("options")
    if not isinstance(entries, list) or not 2 <= len(entries) <= 6:
        return None
    if not all(isinstance(o, Mapping) and _text(o, "id") for o in entries):
        return None
    options = tuple(Option(_text(o, "id"), _text(o, "label"), _text(o, "why")) for o in entries)
    brief = Brief(
        question=_text(raw, "question"),
        context=_text(raw, "context"),
        options=options,
        recommended=_text(raw, "recommended"),
        recommended_reason=_text(raw, "recommended_reason"),
        links=raw["links"] if isinstance(raw.get("links"), Mapping) else {},
        run_id=_text(raw, "run_id"),
        run_namespace=_text(raw, "run_namespace"),
        addressed_to=_text(raw, "addressed_to"),
        asked_via=_text(raw, "asked_via"),
        precedents=tuple(p for p in raw.get("precedents") or () if isinstance(p, Mapping)),
    )
    if not (brief.question and brief.run_id and brief.run_namespace):
        return None
    return brief if brief.option(brief.recommended) is not None else None


def question_status(
    task_status: str, outcome: Mapping[str, Any], deadline: datetime | None, now: datetime
) -> QuestionStatus:
    """The question's status from its task's: `done` reads `settled_by_precedent` when an
    earlier decision settled it, else `answered`; `cancelled`, `wont_do` and `failed` read
    `dismissed`; any other status `expired` once the deadline passed, else `open`. An
    expired question stays open: an answer still records a decision."""
    if task_status == "done":
        return "settled_by_precedent" if outcome.get("settled_by_precedent") else "answered"
    if task_status in _DISMISSED:
        return "dismissed"
    if deadline is not None and to_naive_utc(deadline) <= to_naive_utc(now):
        return "expired"
    return "open"


def resolve_choice(brief: Brief, choice: str, text: str) -> tuple[str, str]:
    """The answer's (choice id, label): `recommended` reads as the recommended option,
    `other` as the answer's own `text`, an option id as that option. ValidationError on
    `choice` for `other` without text and for an id no option has."""
    if choice == "recommended":
        choice = brief.recommended
    if choice == "other":
        if not text.strip():
            raise ValidationError(
                "choice 'other' needs text: the answer in your own words", field="choice"
            )
        return "other", text.strip()
    option = brief.option(choice)
    if option is None:
        ids = ", ".join(o.id for o in brief.options)
        raise ValidationError(
            f"choice {choice!r} names no option; choose one of {ids}, or other", field="choice"
        )
    return option.id, option.label


def option_labelled(options: Sequence[Option], label: str) -> Option | None:
    """The option whose label reads `label`, spacing and case aside, or None."""
    wanted = _norm(label)
    return next((o for o in options if _norm(o.label) == wanted), None)


def alternatives(brief: Brief, chosen: str) -> list[str]:
    """The options not chosen, each as `<label>: <why>` (the label alone when it has no
    why): the decision's alternatives."""
    return [f"{o.label}: {o.why}" if o.why else o.label for o in brief.options if o.id != chosen]


@dataclass(frozen=True, slots=True)
class PrecedentFacts:
    """What the settle rule reads of one precedent (a `DecisionRow`)."""

    memory_key: str
    namespace: str
    outcome: str
    similarity: float
    stage: str
    decision_maker: str
    answered_via: str
    addressed_to: str
    # The decision record version a settled question stores.
    record_id: str


def settles(
    precedents: Sequence[PrecedentFacts], *, addressed_to: str, threshold: float, from_agents: bool
) -> PrecedentFacts | None:
    """The precedent that answers a question addressed to `addressed_to` ('' for anyone)
    without asking, or None. The most similar decided precedent at or above `threshold`
    (the first of equals) settles it when a person answered it (or any answerer, with
    `from_agents`), when its audience covers the question (an unaddressed precedent covers
    anyone; one addressed to a person covers only that person's questions, and only when
    that person made it), and when no other decided precedent at or above the threshold
    has a different outcome: a contested precedent settles nothing."""
    strong = [p for p in precedents if p.stage == "decided" and p.similarity >= threshold]
    if not strong:
        return None
    top = max(strong, key=lambda p: p.similarity)
    if not from_agents and top.answered_via not in PERSON_ANSWERED:
        return None
    if top.addressed_to and (
        top.addressed_to != addressed_to or fold_principal(top.decision_maker) != top.addressed_to
    ):
        return None
    if any(_norm(p.outcome) != _norm(top.outcome) for p in strong):
        return None
    return top
